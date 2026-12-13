//! De banen van een eigenaarslot op HopOS ([`replica_core::lanes`]): het
//! S3-werk van de replica op twee eigen stacks naast die van de eigenaar.
//!
//! Een S3-call parkeert de stack die hem doet. De eigenaar roept de store
//! daarom nooit aan; alles wat S3 raakt, loopt hier:
//!
//! - **Leasebaan**: de leasetaak. Zij bezit de [`Lease`] van het open domein
//!   ([`Lanes::keep`]) en vernieuwt hem op haar eigen timer, elke zesde
//!   termijn (`EXEC.after`, door `Suspender::wait`: de stack slaapt, de
//!   executor wekt hem). Niets anders loopt op deze stack, dus een hangende
//!   upload houdt een vernieuwing nooit op.
//! - **Databaan**: de pomp (de delen en het manifest van elke publicatie) en
//!   het onderhoud, als jobs, met een eigen lokaal handvat en de
//!   S3-verbindingen van deze baan.
//!
//! [`Lanes::spawn`] maakt de twee `applib::stacktask`s van een slot; de host
//! geeft alleen de stackmaten ([`Stacks`]) en opent op de stack van een baan
//! zijn [`LaneSide`]: zijn lokale opslag en zijn store, met eigen
//! verbindingen, die op die stack parkeren. De eigenaar ziet de databaan als
//! [`OwnerLanes`] ([`Lanes::owner`]), een [`Offload`]. De banen van een slot
//! leven zo lang als de app; de domeinen (tenants) van het slot komen en gaan.
use alloc::{boxed::Box, collections::VecDeque, format, string::String, vec::Vec};
use applib::{
    EXEC,
    stacktask::{self, Suspender, Task},
};
use core::{
    cell::{Cell, RefCell},
    future::{Future, poll_fn},
    pin::Pin,
    task::{Poll, Waker},
    time::Duration,
};
use hopsync::{Either, select};
use replica_core::group::time_at;
use replica_core::lanes::{Job, Lane, LaneSide, Offload};
use replica_core::writer::{Lease, RETRY_MS};
/// Eén baan: zijn rij, één job tegelijk op zijn stack.
struct Queue {
    jobs: RefCell<VecDeque<Job>>,
    /// De stack van de baan, wachtend op een job.
    worker: RefCell<Option<Waker>>,
    /// Er loopt een job.
    running: Cell<bool>,
    /// Eigenaars die wachten tot de banen leeg zijn ([`Offload::settle`]).
    idle: RefCell<Vec<Waker>>,
}
impl Queue {
    const fn new() -> Self {
        Queue {
            jobs: RefCell::new(VecDeque::new()),
            worker: RefCell::new(None),
            running: Cell::new(false),
            idle: RefCell::new(Vec::new()),
        }
    }
    fn push(&self, job: Job) {
        self.jobs.borrow_mut().push_back(job);
        if let Some(w) = self.worker.borrow_mut().take() {
            w.wake();
        }
    }
    /// De volgende job, zodra er een is.
    async fn next(&self) -> Job {
        poll_fn(|cx| match self.jobs.borrow_mut().pop_front() {
            Some(job) => Poll::Ready(job),
            None => {
                *self.worker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
    fn is_idle(&self) -> bool {
        !self.running.get() && self.jobs.borrow().is_empty()
    }
    /// Een job is klaar: de eigenaars die op lege banen wachten, kijken opnieuw.
    fn done(&self) {
        self.running.set(false);
        if self.jobs.borrow().is_empty() {
            let waiting = core::mem::take(&mut *self.idle.borrow_mut());
            waiting.into_iter().for_each(Waker::wake);
        }
    }
}
/// De lease die de eigenaar aan de leasetaak gaf: een postvak van één.
struct Handed {
    next: RefCell<Option<(String, Lease)>>,
    /// De eigenaar trok het recht in ([`Lanes::revoked`]): de taak kijkt nu.
    revoked: Cell<bool>,
    /// De leasestack, wachtend op een lease.
    worker: RefCell<Option<Waker>>,
}
impl Handed {
    /// Klaar zodra er een lease in het postvak ligt.
    fn arrives(&self) -> impl Future<Output = ()> + '_ {
        poll_fn(|cx| {
            if self.next.borrow().is_some() || self.revoked.get() {
                Poll::Ready(())
            } else {
                *self.worker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        })
    }
}
/// De twee banen van één eigenaarslot.
pub struct Lanes {
    lease: Handed,
    data: Queue,
}
impl Default for Lanes {
    fn default() -> Self {
        Self::new()
    }
}
impl Lanes {
    /// Banen zonder stacks; [`Lanes::spawn`] maakt ze met.
    pub const fn new() -> Self {
        Lanes {
            lease: Handed {
                next: RefCell::new(None),
                revoked: Cell::new(false),
                worker: RefCell::new(None),
            },
            data: Queue::new(),
        }
    }
    /// Geeft `lease` (de lease op `key`, net geclaimd) aan de leasetaak: zij
    /// vernieuwt hem vanaf nu elke [`Lease::every_ms`], tot zijn recht weg is
    /// (een andere houder, of de eigenaar sloot). Een lease die er nog lag of
    /// liep, wordt vervangen: per slot is er één domein open.
    pub fn keep(&self, key: &str, lease: Lease) {
        *self.lease.next.borrow_mut() = Some((String::from(key), lease));
        if let Some(w) = self.lease.worker.borrow_mut().take() {
            w.wake();
        }
    }
    /// De eigenaar trok het recht van zijn lease in (hij sloot): de leasetaak
    /// wacht haar tik niet af en laat de lease in de store nu verlopen
    /// ([`Lease::expire`]), als de databaan op dat moment leeg is. Loopt of
    /// wacht daar nog een job, dan kan een PUT van deze schrijver onderweg
    /// zijn: de lease blijft staan en loopt vanzelf af, zodat niemand claimt
    /// vóór die PUT geland of verlopen is (12-12-2026, tweede review van v4:
    /// een `current` onderweg bij de sluiting landde na de claim van de
    /// opvolger en verborg diens publicatie).
    pub fn revoked(&self) {
        self.lease.revoked.set(true);
        if let Some(w) = self.lease.worker.borrow_mut().take() {
            w.wake();
        }
    }
    /// De leasetaak, op de stack van de leasebaan: wacht op een lease
    /// ([`Lanes::keep`]) en vernieuwt hem elke zesde termijn met de lease van
    /// `side`, tot zijn recht weg is. Een vernieuwing die de store niet
    /// bevestigde, gaat na [`RETRY_MS`] opnieuw zolang het schrijfrecht nog
    /// geldt (daar redt een snelle herkansing de writes), elke keer na het
    /// dubbele en hoogstens na een tik; is de deadline voorbij, dan op de
    /// gewone tik: een store die niet antwoordt, kost dan niet meer calls
    /// dan een die het doet (`failed` krijgt de sleutel,
    /// voor de ene logregel per storing van de host). Is het recht ingetrokken en de
    /// databaan leeg, dan schrijft zij de lease nog één keer, verlopen
    /// ([`Lease::expire`]); anders loopt hij af ([`Lanes::revoked`]).
    /// `sleep` is de timer (op HopOS het timerwiel van de executor), `clock`
    /// de wandklok (Unix-ms, `None` zolang die niet gezet is: dan geen
    /// vernieuwing, en het recht loopt af op zijn eigen deadline) en de
    /// monotone klok (ms). Keert terug als de taak gestopt wordt.
    pub fn keep_lease(
        &self,
        sus: &Suspender,
        side: &mut dyn LaneSide,
        sleep: Sleep<'_>,
        clock: &dyn Fn() -> (Option<i64>, u64),
        failed: &dyn Fn(&str),
    ) {
        let mut kept: Option<(String, Lease)> = None;
        let mut wait = 0;
        // De store bevestigde de vorige vernieuwing niet: de storing is
        // gemeld, en zo lang wacht de volgende herkansing.
        let mut failing = false;
        let mut retry = RETRY_MS;
        loop {
            self.lease.revoked.set(false);
            let now = || {
                let (wall, mono) = clock();
                Some((wall.and_then(|ms| time_at(ms).ok())?, mono))
            };
            // Een recht dat weg is: ingetrokken laat de lease nog verlopen,
            // maar alleen als er geen PUT meer onderweg kan zijn.
            if kept.as_ref().is_some_and(|(_, l)| l.right().is_lost()) {
                if let (true, Some((key, mut lease)), Some((wall, mono))) =
                    (self.is_idle(), kept.take(), now())
                {
                    let _ = side.lease(&key, lease.ttl_ms(), &mut |backend| {
                        lease.expire(backend, wall, mono);
                    });
                }
                kept = None;
            }
            if let Some(next) = self.lease.next.borrow_mut().take() {
                kept = Some(next);
                wait = 0;
                failing = false;
                retry = RETRY_MS;
            }
            let Some((key, lease)) = kept.as_mut() else {
                if sus.wait(self.lease.arrives()).is_err() {
                    return;
                }
                continue;
            };
            // Eerst slapen: de claim was zelf de eerste bevestiging.
            if wait == 0 {
                wait = lease.every_ms();
            }
            match sus.wait(select(
                self.lease.arrives(),
                sleep(Duration::from_millis(wait)),
            )) {
                Err(_) => return,
                Ok(Either::Left(())) => continue,
                Ok(Either::Right(())) => {}
            }
            wait = lease.every_ms();
            let Some((wall, mono)) = now() else {
                continue;
            };
            let (was, ttl) = (lease.confirmed(), lease.ttl_ms());
            // Een kant die zijn lease niet kan openen: als een store die
            // niet antwoordt.
            let _ = side.lease(key, ttl, &mut |backend| {
                lease.renew(backend, wall, mono);
            });
            if lease.right().is_lost() || lease.confirmed() != was {
                failing = false;
                retry = RETRY_MS;
                continue;
            }
            // Eén regel per storing, niet per poging.
            if !failing {
                failed(key);
            }
            failing = true;
            if lease.right().allows(mono) {
                wait = retry.min(wait);
                retry = retry.saturating_mul(2);
            }
        }
    }
    fn is_idle(&self) -> bool {
        self.data.is_idle()
    }
    /// Twee banen op eigen stacks (`applib::stacktask`), elk op de executor
    /// van de app, voor zo lang als de app leeft. Op de stack van een baan
    /// roept de taak `open(lane, sus, run)` aan: de host opent daar zijn kant
    /// (lokale opslag en store, die op `sus` parkeren) en geeft hem aan
    /// `run`, dat de jobs van die baan draait tot de app de taak dropt. Kan
    /// de host zijn kant niet openen, dan meldt hij dat en keert terug: die
    /// baan loopt dan niet, en de groep ziet zijn jobs nooit landen (zoals
    /// een store die niet antwoordt).
    ///
    /// # Safety
    ///
    /// Het contract van `applib::stacktask::Task::new`, voor het deel van de
    /// host: zijn kant past met zijn diepste call (een opslag- of storecall,
    /// een TLS-handshake, een compactie van replica-core) in de stack van die
    /// baan ([`Stacks`]); `open` keert terug na `Cancelled` (de wacht op de
    /// volgende job of een call van zijn store eindigt dan), bewaart geen
    /// verwijzing naar de stack, doet geen longjmp en draait er geen
    /// SQLite-verbinding op.
    #[allow(
        unsafe_code,
        reason = "de stacks van de banen; het contract staat hierboven"
    )]
    pub unsafe fn spawn<O>(stacks: Stacks, open: O) -> Result<&'static Lanes, SpawnError>
    where
        O: Fn(Lane, &Suspender, &mut dyn FnMut(&mut dyn LaneSide)) + Clone + 'static,
    {
        let lanes: &'static Lanes = Box::leak(Box::new(Lanes::new()));
        for lane in [Lane::Lease, Lane::Data] {
            let open = open.clone();
            let run = move |sus: &Suspender| {
                // Eindigt als de app de taak dropt (de stop).
                open(lane, sus, &mut |side| lanes.run(lane, sus, side));
            };
            // SAFETY: Het deel van de host staat in het contract van deze
            // functie. Het deel van replica: de lus wacht alleen in
            // `Suspender::wait` en keert terug na `Cancelled`; een job van de
            // groep wisselt alleen binnen een opslag- of storecall van de
            // kant, en eigenaar en banen delen alleen `RefCell`s die nooit
            // over zo'n call geleend worden (het rustprotocol van
            // `replica_core::owner`).
            let task = unsafe { Task::new(stacks.of(lane), run) }
                .map_err(|e| SpawnError::Stack(lane, e))?;
            EXEC.get()
                .spawn(task)
                .map_err(|e| SpawnError::Task(lane, format!("{e:?}")))?;
        }
        Ok(lanes)
    }
    /// De banen zoals de eigenaar op `sus` ze ziet; [`Offload::settle`]
    /// wacht op een timer van de executor van de app.
    pub fn owner<'s>(&'s self, sus: &'s Suspender) -> OwnerLanes<'s> {
        OwnerLanes::new(self, sus, &app_sleep)
    }
    /// De lus van baan `lane` op de stack van `sus`, met `side`: de
    /// leasetaak ([`Lanes::keep_lease`], op de timer en de wandklok van de
    /// app), of de jobs van de databaan één voor één. Keert terug als de app
    /// de taak dropt (het wachten eindigt met `Cancelled`).
    pub fn run(&self, lane: Lane, sus: &Suspender, side: &mut dyn LaneSide) {
        match lane {
            Lane::Lease => self.keep_lease(sus, side, &app_sleep, &app_clock, &renewal_failed),
            Lane::Data => {
                while let Ok(job) = sus.wait(self.data.next()) {
                    self.data.running.set(true);
                    job.run(side);
                    self.data.done();
                }
            }
        }
    }
}
/// De wandklok van de app in Unix-milliseconden (`None` zolang de kern hem
/// niet synct) en de monotone klok in milliseconden.
fn app_clock() -> (Option<i64>, u64) {
    let wall = applib::app()
        .and_then(applib::App::wall_ns)
        .and_then(|ns| i64::try_from(ns / 1_000_000).ok());
    (wall, applib::clock::now_ns() / 1_000_000)
}
/// De ene logregel van een vernieuwing die de store niet bevestigde.
fn renewal_failed(key: &str) {
    applib::log!("REPLICA_LEASE_RENEWAL_FAILED key={key} retry_ms={RETRY_MS}");
}
/// De stackmaten van de banen van een slot, in bytes (64 KiB tot 16 MiB,
/// zoals `applib::stacktask`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stacks {
    /// De leasebaan: één kleine voorwaardelijke call tegelijk en zijn TLS-handshake.
    pub lease: usize,
    /// De databaan: de uploads, de manifesten, het onderhoud (ook een
    /// compactie) en hun TLS-handshakes.
    pub data: usize,
}
impl Stacks {
    /// De leasebaan: 2 MiB.
    pub const LEASE: usize = 2 << 20;
    /// [`Stacks::LEASE`] voor de leasebaan, `data` (minstens zoveel) voor de databaan.
    pub fn new(data: usize) -> Self {
        Stacks {
            lease: Self::LEASE,
            data: data.max(Self::LEASE),
        }
    }
    fn of(self, lane: Lane) -> usize {
        match lane {
            Lane::Lease => self.lease,
            Lane::Data => self.data,
        }
    }
}
/// Een baan kon niet starten ([`Lanes::spawn`]).
#[derive(Debug)]
pub enum SpawnError {
    /// Zijn stack: een maat buiten het bereik, of geen geheugen.
    Stack(Lane, stacktask::Error),
    /// De executor van de app nam de taak niet aan (vol, of te veel taken).
    Task(Lane, String),
}
/// Een timer van de executor van de app, de grens van [`Offload::settle`].
fn app_sleep<'s>(d: Duration) -> Pin<Box<dyn Future<Output = ()> + 's>> {
    Box::pin(EXEC.get().after(d))
}
/// Een slaap van `Duration` op de timer van de host (bijvoorbeeld zijn
/// deadlinewiel), voor de grens van [`Offload::settle`].
pub type Sleep<'s> = &'s dyn Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + 's>>;
/// De banen zoals één eigenaar ze ziet: hij parkeert op zijn eigen stack
/// (`sus`) om ze te laten lopen.
pub struct OwnerLanes<'s> {
    lanes: &'s Lanes,
    sus: &'s Suspender,
    sleep: Sleep<'s>,
}
impl<'s> OwnerLanes<'s> {
    /// De eigenaar op `sus` met de `lanes` van zijn slot; `sleep` begrenst
    /// het wachten van [`Offload::settle`].
    pub fn new(lanes: &'s Lanes, sus: &'s Suspender, sleep: Sleep<'s>) -> Self {
        OwnerLanes { lanes, sus, sleep }
    }
}
impl Offload for OwnerLanes<'_> {
    fn push(&self, job: Job) {
        self.lanes.data.push(job);
    }
    fn settle(&self, ms: u64) -> bool {
        let lanes = self.lanes;
        let idle = poll_fn(|cx| {
            if lanes.is_idle() {
                return Poll::Ready(());
            }
            let mut idle = lanes.data.idle.borrow_mut();
            if !idle.iter().any(|w| w.will_wake(cx.waker())) {
                idle.push(cx.waker().clone());
            }
            Poll::Pending
        });
        let waited = self
            .sus
            .wait(select(idle, (self.sleep)(Duration::from_millis(ms))));
        matches!(waited, Ok(Either::Left(()))) || lanes.is_idle()
    }
}
