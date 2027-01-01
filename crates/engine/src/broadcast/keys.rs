//! The entry initialization job commits or rolls back KeyReservation while
//! holding the lifecycle lock. PublishClaim releases the publisher token on drop.
use super::*;

/// The `key:` label an admitted identity owns, as its profile read at admission.
///
/// Ownership has one rule: a label (`""` for none) is reserved when an identity is admitted and
/// stays with it until the identity is deleted or its admission fails. Publishing uses the
/// reserved label and takeovers the reserved provenance, never the live profile, so changing
/// `broadcast.options` or `broadcast.key_names` moves no label between admitted identities. The
/// only other way to lose one: an identity admitted with an explicit label takes it from
/// one that holds it by default.
pub(super) struct KeyLabel {
    pub(super) holder: String,
    /// The profile named the label (`key_label`) when the holder was admitted.
    explicit: bool,
    /// An admission with this label in its profile, waiting for its identity to take it over.
    taker: Option<String>,
}

/// Label → the identity that owns it.
pub(super) type KeyLabels = StdMutex<BTreeMap<String, KeyLabel>>;

/// A label an admission reserved. One held by default by another broadcast is taken over only
/// once the new identity exists: until then that broadcast keeps it and goes on publishing.
pub(super) struct KeyReservation {
    labels: Arc<KeyLabels>,
    publisher: Option<Arc<crate::key_names::Publisher>>,
    name: String,
    slot: String,
    explicit: bool,
    /// The broadcast that holds the label by default, while the takeover waits for the identity.
    from: Option<String>,
}

impl KeyReservation {
    /// The new identity exists: take a label over from the broadcast that still holds it by
    /// default. One that an explicit label took in the meantime stays with it.
    pub(super) fn commit(&self) {
        if self.from.is_none() {
            return;
        }
        let mut labels = self.labels.lock().unwrap();
        // The holder it was taken from was deleted and another explicit label took the slot.
        if let Some(held) = labels
            .get(&self.slot)
            .filter(|held| held.explicit && held.holder != self.name)
        {
            crate::alog!(
                "[keyname] {}: no key name: its label is used by broadcast {}",
                self.name,
                held.holder
            );
            return;
        }
        if let Some(publisher) = &self.publisher {
            publisher.evict(&self.slot);
        }
        labels.retain(|_, held| held.holder != self.name);
        let mine = KeyLabel {
            holder: self.name.clone(),
            explicit: self.explicit,
            taker: None,
        };
        labels.insert(self.slot.clone(), mine);
    }

    /// The new identity was never made: release a label it reserved. A takeover took nothing,
    /// and gives up its turn.
    pub(super) fn roll_back(self) {
        if self.from.is_none() {
            release_key_label(&self.labels, &self.name);
            return;
        }
        let mut labels = self.labels.lock().unwrap();
        let Some(held) = labels.get_mut(&self.slot) else {
            return;
        };
        if held.taker.as_deref() == Some(self.name.as_str()) {
            held.taker = None;
        } else if held.holder == self.name {
            // The holder it waited for was deleted meanwhile and left the label to it.
            labels.remove(&self.slot);
        }
    }
}

/// Free `name`'s label. One an explicit admission is waiting to take over is that admission's
/// from now on, so nobody else can take it while its identity is saved.
pub(super) fn release_key_label(labels: &KeyLabels, name: &str) {
    let mut labels = labels.lock().unwrap();
    for held in labels.values_mut().filter(|held| held.holder == name) {
        if let Some(taker) = held.taker.take() {
            *held = KeyLabel {
                holder: taker,
                explicit: true,
                taker: None,
            };
        }
    }
    labels.retain(|_, label| label.holder != name);
}

/// A publisher's claim, released when its task ends, is cancelled or is aborted.
struct PublishClaim {
    publisher: Arc<crate::key_names::Publisher>,
    broadcast: String,
    token: u64,
}

impl Drop for PublishClaim {
    fn drop(&mut self) {
        self.publisher.release(&self.broadcast, self.token);
    }
}

impl BroadcastRegistry {
    /// Install the `key:` name publisher; `all` gives every broadcast a key name.
    pub(crate) fn set_key_publisher(
        &self,
        publisher: Option<Arc<crate::key_names::Publisher>>,
        all: bool,
    ) {
        *self.key_publisher.lock().unwrap() = publisher;
        self.key_names_all.store(all, Ordering::SeqCst);
    }

    /// The label `name`'s key name uses under `profile` (`Some(None)` for no label), or `None`
    /// when the broadcast has no key name. The default label is the broadcast name in lowercase.
    pub(super) fn key_label(
        &self,
        name: &str,
        profile: Option<&BroadcastOptions>,
    ) -> Option<Option<String>> {
        let wanted = self.key_names_all.load(Ordering::SeqCst)
            || profile.is_some_and(|options| options.key_name || options.key_label.is_some());
        if !wanted {
            return None;
        }
        Some(
            match profile.and_then(|options| options.key_label.as_deref()) {
                Some("") => None,
                Some(label) => Some(label.to_owned()),
                None => Some(name.to_ascii_lowercase()),
            },
        )
    }

    /// `name`'s `key:` name and its publishing status, once it is being published.
    pub fn key_name_status(&self, name: &str) -> Option<crate::key_names::PublishStatus> {
        self.key_publisher
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|publisher| publisher.status(name))
    }

    /// Take the label `name`'s key name uses under `profiles`, for `name`'s admission
    /// ([`KeyLabel`]). `Ok(true)` when taken, `Ok(false)` when the broadcast has no usable key
    /// name, `Err(holder)` when another broadcast holds it. An explicit `key_label` beats a
    /// default one, whichever came first: a default label another profile names explicitly is
    /// never taken, and an explicit one takes its label over from a broadcast admitted with it
    /// by default.
    pub(super) fn reserve_key_label(
        &self,
        name: &str,
        profiles: &BTreeMap<String, BroadcastOptions>,
    ) -> Result<Option<KeyReservation>, String> {
        let Some((slot, explicit)) = self.wanted_key_label(name, profiles, true)? else {
            return Ok(None);
        };
        let mut labels = self.key_labels.lock().unwrap();
        let from = match labels.get_mut(&slot).filter(|held| held.holder != name) {
            Some(held) if explicit && !held.explicit => {
                // One takeover at a time: the first explicit admission has the label.
                if let Some(taker) = held.taker.as_ref().filter(|taker| *taker != name) {
                    return Err(taker.clone());
                }
                crate::alog!(
                    "[keyname] {name}: takes its explicit key label over from broadcast {}",
                    held.holder
                );
                held.taker = Some(name.to_owned());
                Some(held.holder.clone())
            }
            Some(held) => return Err(held.holder.clone()),
            None => None,
        };
        if from.is_none() {
            let taker = labels
                .get(&slot)
                .filter(|held| held.holder == name)
                .and_then(|held| held.taker.clone());
            labels.retain(|_, held| held.holder != name);
            let mine = KeyLabel {
                holder: name.to_owned(),
                explicit,
                taker,
            };
            labels.insert(slot.clone(), mine);
        }
        Ok(Some(KeyReservation {
            labels: Arc::clone(&self.key_labels),
            publisher: self.key_publisher.lock().unwrap().clone(),
            name: name.to_owned(),
            slot,
            explicit,
            from,
        }))
    }

    /// The label slot a new identity `name` would reserve under `profiles` and whether its
    /// profile names it, `Ok(None)` without a usable key name, `Err(owner)` when another
    /// profile names that label explicitly. Takes nothing.
    fn wanted_key_label(
        &self,
        name: &str,
        profiles: &BTreeMap<String, BroadcastOptions>,
        log: bool,
    ) -> Result<Option<(String, bool)>, String> {
        if self.key_publisher.lock().unwrap().is_none() {
            return Ok(None);
        }
        let profile = profiles.get(name);
        let Some(label) = self.key_label(name, profile) else {
            return Ok(None);
        };
        if label
            .as_deref()
            .is_some_and(|label| !resolve::name::valid_label(label))
        {
            if log {
                crate::alog!(
                    "[keyname] {name}: no key name: the broadcast name is not a valid label; set key_label"
                );
            }
            return Ok(None);
        }
        let slot = label.unwrap_or_default();
        let explicit = profile.is_some_and(|options| options.key_label.is_some());
        if !explicit {
            if let Some((owner, _)) = profiles.iter().find(|(other, options)| {
                other.as_str() != name && options.key_label.as_deref() == Some(slot.as_str())
            }) {
                return Err(owner.clone());
            }
        }
        Ok(Some((slot, explicit)))
    }

    /// Whether admitting a new identity `name` would find its label taken, by an identity
    /// already admitted or by one of `claimed` (label → explicit) this caller admits first.
    /// Takes nothing: the admission checks again.
    pub(super) fn check_key_label(
        &self,
        name: &str,
        claimed: &mut BTreeMap<String, bool>,
    ) -> Result<(), BroadcastError> {
        let profiles = self.options();
        let Some((slot, explicit)) = self
            .wanted_key_label(name, &profiles, false)
            .map_err(|_| BroadcastError::KeyLabelInUse)?
        else {
            return Ok(());
        };
        let labels = self.key_labels.lock().unwrap();
        let held = labels
            .get(&slot)
            .filter(|held| held.holder != name)
            .map(|held| held.explicit || held.taker.as_ref().is_some_and(|taker| taker != name))
            .or(claimed.get(&slot).copied());
        // An explicit label takes its slot over from one held by default.
        if held.is_some_and(|other| !explicit || other) {
            return Err(BroadcastError::KeyLabelInUse);
        }
        claimed.insert(slot, explicit);
        Ok(())
    }

    /// The `key:` name `name` has: only while it holds its label, which a broadcast takes when
    /// it is admitted.
    pub fn key_name(&self, name: &str) -> Option<String> {
        if let Some(status) = self.key_name_status(name) {
            return Some(status.name);
        }
        let publisher = self.key_publisher.lock().unwrap().clone()?;
        let labels = self.key_labels.lock().unwrap();
        let (slot, _) = labels.iter().find(|(_, held)| held.holder == name)?;
        Some(publisher.name((!slot.is_empty()).then_some(slot.as_str())))
    }

    /// Start publishing `name`'s key name under the label it was admitted with, if any: one
    /// task, cancelled with the entry, and ending if the broadcast loses its label to an
    /// explicit one.
    pub(super) fn start_key_name(
        &self,
        entry: &BroadcastEntry,
        tasks: &mut Vec<JoinHandle<()>>,
        name: &str,
        bc: &Broadcast,
    ) {
        let Some(publisher) = self.key_publisher.lock().unwrap().clone() else {
            return;
        };
        // Claimed under the label lock, so a takeover either evicts this claim or is seen here.
        let (slot, claimed) = {
            let labels = self.key_labels.lock().unwrap();
            let Some((slot, _)) = labels.iter().find(|(_, held)| held.holder == name) else {
                return;
            };
            let label = (!slot.is_empty()).then_some(slot.as_str());
            (slot.clone(), publisher.claim(name, label))
        };
        let claim = match claimed {
            Ok(token) => PublishClaim {
                publisher: Arc::clone(&publisher),
                broadcast: name.to_owned(),
                token,
            },
            Err(error) => {
                crate::alog!("[keyname] {name}: no key name ({})", error.code());
                return;
            }
        };
        let label = (!slot.is_empty()).then_some(slot);
        crate::alog!(
            "[keyname] {name}: publishing {}",
            publisher.name(label.as_deref())
        );
        let run = Arc::clone(&publisher).run(
            name.to_owned(),
            claim.token,
            label,
            Arc::clone(&bc.transport_bytes),
            Some(bc.infohash),
        );
        let mut cancel = entry.state.cancel.subscribe();
        let task = tokio::spawn(async move {
            let _claim = claim;
            tokio::select! { biased; () = cancelled(&mut cancel) => {}, () = run => {} }
        });
        entry.aborters.lock().unwrap().push(task.abort_handle());
        tasks.push(task);
    }
}
/// Whether any broadcast may have a `key:` name: `OUTPACE_BROADCAST_KEY_NAMES` or a profile
/// with `key_name` or `key_label`.
fn key_names_wanted(config: &Config) -> bool {
    config.broadcast_key_names
        || config
            .broadcast_options
            .values()
            .any(|options| options.key_name || options.key_label.is_some())
}

/// Load the broadcast key and install the `key:` name publisher when any broadcast may have a
/// key name: `OUTPACE_BROADCAST_KEY_NAMES` or a profile with `key_name` or `key_label`. A key
/// that cannot be read or created stops startup. Private peer mode uses no DHT, so it
/// publishes no key name.
pub(crate) fn configure_key_names(
    registry: &BroadcastRegistry,
    config: &Config,
) -> Result<(), Box<dyn std::error::Error>> {
    if !key_names_wanted(config) {
        return Ok(());
    }
    check_key_labels(&config.broadcast_options, config.broadcast_key_names)?;
    if config.peer_policy.is_private() {
        crate::alog!("[keyname] key names need the DHT, which private peer mode does not use: not publishing any");
        return Ok(());
    }
    let publisher = load_key_publisher(config)?;
    registry.set_key_publisher(Some(Arc::new(publisher)), config.broadcast_key_names);
    Ok(())
}

/// Apply `broadcast.key_names` and the profiles' key-name opt-ins of a running engine to the
/// identities admitted afterwards. The broadcast key is loaded the first time any broadcast
/// may have a key name, and kept once loaded; names already published stay published. A key
/// that cannot be loaded is logged and broadcasts get no key name; the next change to
/// `broadcast.key_names` or the profiles tries to load it again.
pub(crate) fn update_key_names(registry: &BroadcastRegistry, config: &Config) {
    let installed = registry.key_publisher.lock().unwrap().is_some();
    if !installed && key_names_wanted(config) && !config.peer_policy.is_private() {
        match load_key_publisher(config) {
            Ok(publisher) => {
                registry.set_key_publisher(Some(Arc::new(publisher)), config.broadcast_key_names);
            }
            Err(error) => crate::alog!(
                "[keyname] key names stay off until broadcast.key_names or broadcast.options changes again: {error}"
            ),
        }
        return;
    }
    registry
        .key_names_all
        .store(config.broadcast_key_names, Ordering::SeqCst);
}

/// The `key:` name publisher over the broadcast key under `config`'s data directory, created
/// there on first use.
fn load_key_publisher(config: &Config) -> Result<crate::key_names::Publisher, String> {
    let seed = crate::key_names::load_or_create_seed(&config.data_dir).map_err(|error| {
        format!(
            "cannot read or create the broadcast key {}: {error}",
            crate::key_names::seed_path(&config.data_dir).display()
        )
    })?;
    let publisher = crate::key_names::Publisher::new(
        seed,
        acestream_swarm::dht::item::Nodes::Mainline,
        crate::key_names::PublishTimings::DEFAULT,
    )
    .with_seq_store(&config.data_dir)
    .map_err(|error| {
        format!(
            "cannot read the key-name sequence numbers {}: {error}",
            config.data_dir.join(crate::key_names::SEQ_FILE).display()
        )
    })?;
    crate::alog!(
        "[keyname] broadcast key loaded; key names start with key:{}",
        hex::encode(publisher.public_key())
    );
    Ok(publisher)
}

/// The effective `key:` labels of the configured profiles must not collide: an explicit
/// `key_label` is unique (checked with the profiles), and two default labels (lowercased
/// names, for example `Foo` and `foo`) stop startup. A default label that another profile
/// names explicitly loses to it, deterministically: that broadcast gets no key name.
pub(crate) fn check_key_labels(
    profiles: &BTreeMap<String, BroadcastOptions>,
    all: bool,
) -> Result<(), String> {
    key_label_check(profiles, all, true)
}

/// [`check_key_labels`] for a configuration that is only validated (`PATCH /properties`):
/// the same refusals, without logging the labels a profile loses.
pub(crate) fn validate_key_labels(config: &Config) -> Result<(), String> {
    if !key_names_wanted(config) {
        return Ok(());
    }
    key_label_check(&config.broadcast_options, config.broadcast_key_names, false)
}

fn key_label_check(
    profiles: &BTreeMap<String, BroadcastOptions>,
    all: bool,
    log: bool,
) -> Result<(), String> {
    let explicit: BTreeSet<&str> = profiles
        .values()
        .filter_map(|options| options.key_label.as_deref())
        .collect();
    let mut defaults: BTreeMap<String, &str> = BTreeMap::new();
    for (name, options) in profiles {
        if options.key_label.is_some() || !(all || options.key_name) {
            continue;
        }
        let label = name.to_ascii_lowercase();
        if explicit.contains(label.as_str()) {
            if log {
                crate::alog!(
                    "[keyname] {name}: no key name: another profile names its label explicitly"
                );
            }
            continue;
        }
        if let Some(other) = defaults.insert(label, name) {
            return Err(format!(
                "broadcasts {other} and {name} would share one key: label; give one of them a key_label"
            ));
        }
    }
    Ok(())
}
