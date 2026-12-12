//! Het bestaande uitdunningsschema en veilige verwijdering van verlopen generaties.
use crate::{
    Error, Result,
    compact::{self, Window},
    manifest::{Layout, Manifest},
    marker::{self, LocalMarker, Marker},
    object::{self, Store},
    replication, reserve,
    time::Time,
};
use alloc::vec::Vec;
use replica_sqlite::Storage;
/// De schrijver achter een lange ronde (compactie, uitdunnen, verlopen
/// generaties): zijn fencing-token en wat hij vraagt vóór hij schrijft of
/// weggooit. Een ronde duurt lang; een schrijver die halverwege zijn lease
/// verliest, stopt op die plek ([`Error::LeaseLost`] in de eigenaar).
pub trait Fence<B, S> {
    /// Het token voor de manifesten van deze ronde ([`Manifest::lease`]).
    fn token(&self) -> u64;
    /// Vóór elke PUT en elke DELETE: mag deze schrijver nog, op de klok van `b`?
    fn write(&mut self, b: &mut B) -> Result;
    /// Vóór elke reeks DELETEs: de lease in de store bevestigen, een
    /// round-trip en geen klok (Neon doet dat met zijn generaties). Een
    /// gelekt object is veilig, een te vroeg verwijderd niet.
    fn deletes(&mut self, b: &mut B, store: &mut S) -> Result;
}
/// Eén niveau: gehele seconden, vensters oplopend en onderling deelbaar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    /// Grootte van een gesloten venster.
    pub window: u64,
    /// Bewaartermijn op dit niveau; het hoogste niveau leeft met zijn generatie mee.
    pub keep: u64,
}
/// Gevalideerd schema, maximaal 32 niveaus.
pub struct Schedule {
    levels: Vec<Level>,
}
impl Schedule {
    /// Het standaardschema: 15m:2h, 1h:24h, 24h:168h.
    pub fn defaults() -> Result<Self> {
        Self::new(&[
            Level {
                window: 900,
                keep: 7200,
            },
            Level {
                window: 3600,
                keep: 86400,
            },
            Level {
                window: 86400,
                keep: 604800,
            },
        ])
    }
    /// Alle vensters zijn ten minste één minuut en passen in een duur van
    /// hoogstens 2^63 ns (ongeveer 292 jaar).
    pub fn new(levels: &[Level]) -> Result<Self> {
        if levels.is_empty() || levels.len() > 32 {
            return Err(Error::Limit);
        }
        let mut previous = 0;
        for l in levels {
            if l.window < 60
                || l.keep < l.window
                || l.keep > i64::MAX as u64 / 1_000_000_000
                || (previous != 0 && (l.window <= previous || !l.window.is_multiple_of(previous)))
            {
                return Err(Error::State);
            }
            previous = l.window;
        }
        let mut out = Vec::new();
        reserve(&mut out, levels.len())?;
        out.extend_from_slice(levels);
        Ok(Self { levels: out })
    }
    /// Leest de window:keep-notatie (`15m:2h,1h:24h`), met begrensde invoer.
    pub fn parse(text: &str) -> Result<Self> {
        if text.len() > 4096 {
            return Err(Error::Limit);
        }
        let text = text.trim();
        if text.is_empty() {
            return Self::defaults();
        }
        let mut levels = Vec::new();
        for item in text.split(',') {
            if levels.len() >= 32 {
                return Err(Error::Limit);
            }
            let (window, keep) = item.trim().split_once(':').ok_or(Error::State)?;
            let duration = |s: &str| -> Result<u64> {
                let n = hop_types::time::parse_duration(s.trim()).map_err(|_| Error::State)?;
                if !n.is_multiple_of(1_000_000_000) {
                    return Err(Error::State);
                }
                Ok(n / 1_000_000_000)
            };
            crate::grow(&mut levels, 1, 32)?;
            levels.push(Level {
                window: duration(window)?,
                keep: duration(keep)?,
            });
        }
        Self::new(&levels)
    }
    /// De ingestelde niveaus, in volgorde van fijn naar grof.
    pub fn levels(&self) -> &[Level] {
        &self.levels
    }
    /// Nog niet gepubliceerde gesloten vensters; grenspunten horen bij het venster ervoor.
    pub fn elapsed(&self, layout: &Layout, level: u32, now: Time) -> Result<Vec<(Time, Time)>> {
        let config = self
            .levels
            .get(level.checked_sub(1).ok_or(Error::State)? as usize)
            .ok_or(Error::State)?;
        let size = config.window as i64;
        let mut starts = Vec::new();
        reserve(&mut starts, layout.commits().len())?;
        let mut merged = Vec::new();
        reserve(&mut merged, layout.commits().len())?;
        merged.extend(
            layout
                .commits()
                .iter()
                .filter(|m| m.level == level)
                .map(|m| m.start),
        );
        merged.sort_unstable();
        // time.Time.Truncate is verankerd op jaar 0001, ook voor weekvensters.
        const ANCHOR: i64 = 62135596800;
        for m in layout.commits().iter().filter(|m| m.level + 1 == level) {
            let at = if level == 1 { m.at } else { m.end };
            let absolute = at.seconds() + ANCHOR;
            let mut start = absolute.div_euclid(size) * size - ANCHOR;
            if start == at.seconds() && at.nanos() == 0 {
                start -= size;
            }
            let start = Time::unix(start, 0)?;
            let end = Time::unix(start.seconds() + size, 0)?;
            if end <= now && merged.binary_search(&start).is_err() {
                starts.push(start);
            }
        }
        starts.sort_unstable();
        starts.dedup();
        let mut out = Vec::new();
        reserve(&mut out, starts.len())?;
        for start in starts {
            out.push((start, Time::unix(start.seconds() + size, 0)?));
        }
        Ok(out)
    }
}
/// Generaties vernieuwen op leeftijd, nooit alleen omdat veel bytes zijn verstuurd.
pub fn renewal_due(marker: &Marker, now: Time, generation_seconds: u64) -> Result<bool> {
    if now.seconds() < 1_577_836_800
        || generation_seconds == 0
        || generation_seconds > i64::MAX as u64
    {
        return Err(Error::State);
    }
    Ok(!marker.complete
        || marker.generation.is_empty()
        || now.seconds().saturating_sub(marker.started_at.seconds()) > generation_seconds as i64)
}
/// Meetlat van een onderhoudsronde.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Report {
    /// Gepubliceerde nieuwe vensters.
    pub merged: usize,
    /// Verwijderde fijnere manifesten; orphan data kan na een fout blijven bestaan.
    pub pruned: usize,
}
/// Geheugengrenzen voor één onderhoudsronde.
pub struct Budget {
    /// Maximale databasepagina's in de winnende-paginakaart.
    pub pages: u32,
    /// Paginabytes per uitvoersegment.
    pub segment_bytes: usize,
}
/// Eén actorronde; de app plant dit hoogstens eens per minuut en bewaart het tijdstip
/// ook na een fout, zodat een onbereikbare bucket geen hot retrylus veroorzaakt.
///
/// `fence` ([`Fence`]) loopt vóór elke PUT en DELETE van de ronde, en
/// bevestigt de lease in de store vóór elke reeks DELETEs.
#[allow(clippy::too_many_arguments)]
pub fn run<B: Storage, S: Store, F: Fence<B, S>>(
    b: &mut B,
    store: &mut S,
    namespace: &str,
    local: &mut LocalMarker,
    schedule: &Schedule,
    now: Time,
    budget: Budget,
    fence: &mut F,
) -> Result<Report> {
    if now.seconds() < 1_577_836_800 {
        return Err(Error::State);
    }
    let generation = crate::string(&local.value.generation)?;
    let sequence = local.value.sequence;
    run_with(
        b,
        store,
        namespace,
        &generation,
        |last| last == sequence,
        schedule,
        now,
        budget,
        fence,
        |b, store, fence, window, inputs| {
            compact::merge(b, store, namespace, local, window, inputs, fence)
        },
    )
}
/// Zoals [`run`], als taak naast de eigenaar: de frontier `sealed_at` is al
/// duurzaam vastgelegd (en ligt op of na `now`), de marker wordt niet geraakt,
/// en commits die intussen landen horen erbij (`sequence` is een ondergrens).
/// `fence` zoals bij [`run`].
#[allow(clippy::too_many_arguments)]
pub fn run_sealed<B: Storage, S: Store, F: Fence<B, S>>(
    b: &mut B,
    store: &mut S,
    namespace: &str,
    generation: &str,
    sequence: u64,
    sealed_at: Time,
    schedule: &Schedule,
    now: Time,
    budget: Budget,
    fence: &mut F,
) -> Result<Report> {
    // Elk verstreken venster eindigt op een hele seconde, uiterlijk `now`.
    if now.seconds() < 1_577_836_800 || sealed_at.seconds() < now.seconds() {
        return Err(Error::State);
    }
    run_with(
        b,
        store,
        namespace,
        generation,
        |last| last >= sequence,
        schedule,
        now,
        budget,
        fence,
        |b, store, fence, window, inputs| {
            compact::merge_sealed(
                b, store, namespace, generation, sealed_at, window, inputs, fence,
            )
        },
    )
}
#[allow(clippy::too_many_arguments)]
fn run_with<B: Storage, S: Store, F: Fence<B, S>>(
    b: &mut B,
    store: &mut S,
    namespace: &str,
    generation: &str,
    sequence: impl Fn(u64) -> bool,
    schedule: &Schedule,
    now: Time,
    budget: Budget,
    fence: &mut F,
    mut merge: impl FnMut(&mut B, &mut S, &mut F, Window, &[&Manifest]) -> Result<Manifest>,
) -> Result<Report> {
    let prefix = replication::generation_prefix(namespace, generation)?;
    let mut layout = object::layout(store, &prefix)?;
    if !layout
        .plan(None)?
        .last()
        .is_some_and(|m| sequence(m.sequence))
    {
        return Err(Error::Gap);
    }
    let mut report = Report::default();
    for level in 1..=schedule.levels.len() as u32 {
        for (start, end) in schedule.elapsed(&layout, level, now)? {
            let mut inputs: Vec<&Manifest> = Vec::new();
            reserve(&mut inputs, layout.commits().len())?;
            for m in layout.commits().iter().filter(|m| m.level + 1 == level) {
                if (level == 1 && m.at > start && m.at <= end)
                    || (level > 1 && m.start >= start && m.end <= end)
                {
                    inputs.push(m);
                }
            }
            inputs.sort_unstable_by_key(|m| m.first);
            if inputs.is_empty() {
                continue;
            }
            let manifest = merge(
                b,
                store,
                fence,
                Window {
                    level,
                    start,
                    end,
                    page_limit: budget.pages,
                    segment_bytes: budget.segment_bytes,
                },
                &inputs,
            )?;
            layout.add_window(manifest, &prefix)?;
            report.merged += 1;
        }
    }
    let mut live = Vec::new();
    reserve(&mut live, layout.commits().len())?;
    live.extend(layout.commits());
    for old in layout.commits() {
        let expired = if old.level == 0 {
            old.at
                < Time::unix(
                    now.seconds() - schedule.levels[0].window as i64,
                    now.nanos(),
                )?
        } else if (old.level as usize) < schedule.levels.len() {
            old.end
                < Time::unix(
                    now.seconds() - schedule.levels[old.level as usize - 1].keep as i64,
                    now.nanos(),
                )?
        } else {
            false
        };
        if !expired {
            continue;
        }
        let Some(replacement) = layout.commits().iter().find(|m| {
            m.level == old.level + 1 && m.first <= old.first && m.sequence >= old.sequence
        }) else {
            continue;
        };
        let key = if old.level == 0 {
            replication::raw_key(&prefix, old.sequence, old.at)?
        } else {
            compact::window_key(&prefix, old.level, old.start, old.end)?
        };
        // Alleen overblijvende referenties beschermen delen; het te verwijderen
        // manifest zelf mag zijn eigen cleanup niet verhinderen.
        live.retain(|m| !core::ptr::eq(*m, old));
        compact::prune(b, store, &key, old, replacement, &live, fence)?;
        report.pruned += 1;
    }
    Ok(report)
}
/// Verwijdert verlopen generaties in volgorde snapshot -> manifesten -> data.
/// Iedere fout stopt vóór verdere dependencies verdwijnen. Current wordt nooit gepruned.
/// `fence` zoals bij [`run`]: de lease in de store vóór elke reeks DELETEs.
///
/// Wijst current niet naar `keep`, dan is dat alleen goed te maken als de
/// snapshot van die andere generatie een lager token heeft dan deze
/// schrijver: dan zette een oude schrijver hem nog, na de overname (zijn
/// generatievernieuwing was onderweg). Deze ronde zet current dan terug.
/// Anders [`Error::State`]: geen bewijs, niets aangeraakt.
pub fn generations<B: Storage, S: Store, F: Fence<B, S>>(
    b: &mut B,
    store: &mut S,
    namespace: &str,
    keep: &str,
    now: Time,
    retention_seconds: u64,
    fence: &mut F,
) -> Result<usize> {
    if now.seconds() < 1_577_836_800
        || retention_seconds == 0
        || retention_seconds > i64::MAX as u64
    {
        return Err(Error::State);
    }
    marker::generation_time(keep)?;
    let pointer = object::key(namespace, "/current")?;
    let current = object::committed(store, &pointer, 255)?;
    let current = core::str::from_utf8(&current)
        .map_err(|_| Error::Corrupt)?
        .trim();
    if current != keep {
        // Onleesbaar of zonder token: geen bewijs, dus niets aanraken.
        let lease = replication::generation_prefix(namespace, current)
            .and_then(|prefix| {
                object::read_manifest(store, &object::key(&prefix, "snapshot")?, &prefix)
            })
            .map_or(0, |m| m.lease);
        if lease == 0 || lease >= fence.token() {
            return Err(Error::State);
        }
        fence.deletes(b, store)?;
        fence.write(b)?;
        store.put(&pointer, keep.as_bytes())?;
    }
    let prefix = object::key(namespace, "/generations/")?;
    // Data segments can number in the millions; only generation prefixes belong
    // in this inventory. Deletion resumes in bounded batches on later ticks.
    const DELETE_BUDGET: usize = 128;
    let mut generations = store.directories(&prefix, 4096)?;
    if generations.len() > 4096 {
        return Err(Error::Limit);
    }
    generations.sort_unstable();
    generations.dedup();
    let mut removed = 0;
    for generation in generations {
        let id = generation
            .strip_prefix(&prefix)
            .and_then(|s| s.strip_suffix('/'))
            .ok_or(Error::Corrupt)?;
        if id.is_empty() || id.contains('/') || generation.len() > 1024 {
            return Err(Error::Corrupt);
        }
        if id == keep {
            continue;
        }
        let Ok(created) = marker::generation_time(id) else {
            continue;
        };
        let age = now.seconds().saturating_sub(created.seconds());
        if age <= 86400 && age <= retention_seconds as i64 {
            continue;
        }
        let snapshot = object::key(&generation, "snapshot")?;
        let complete = match store.get(&snapshot, crate::manifest::MAX_MANIFEST_BYTES) {
            Ok(_) => true,
            Err(object::StoreError::Missing) => false,
            Err(e) => return Err(e.into()),
        };
        if age <= retention_seconds as i64 && (complete || age <= 86400) {
            continue;
        }
        // Remove the restoration entry point first, then manifests, then data.
        // Failed metadata deletion must never remove its dependencies.
        if complete {
            fence.deletes(b, store)?;
            fence.write(b)?;
            store.delete(&snapshot)?;
            removed += 1;
        }
        for suffix in ["L", ""] {
            let batch_prefix = object::key(&generation, suffix)?;
            loop {
                if removed == DELETE_BUDGET {
                    return Ok(removed);
                }
                let batch = store.list_batch(&batch_prefix, DELETE_BUDGET - removed)?;
                if batch.is_empty() {
                    break;
                }
                if batch.len() > DELETE_BUDGET - removed {
                    return Err(Error::Limit);
                }
                fence.deletes(b, store)?;
                for entry in batch {
                    if entry.key.len() > 1024 || !entry.key.starts_with(&batch_prefix) {
                        return Err(Error::Corrupt);
                    }
                    fence.write(b)?;
                    store.delete(&entry.key)?;
                    removed += 1;
                }
            }
        }
    }
    Ok(removed)
}
