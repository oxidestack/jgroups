//! `FILE_PING` (`protocols/FILE_PING.java`): discovery over a store every member reads and writes, a directory here
//! and a table for [`JDBC_PING2`](super::jdbc_ping2), which extends it. A member finds the others by reading the store;
//! the coordinator rewrites it when the view changes.
//!
//! [`FilePing`] is both protocols and [`PingHooks`] is what a subclass of either overrides: every method has JGroups's
//! own behaviour by default, `FilePing::default_*` being `super`. [`class`] makes the protocol for a
//! [`ProtocolStack`](crate::stack::ProtocolStack); a stack configuration that names `FILE_PING` gets it too.
//!
//! JGroups removes its own data in a JVM shutdown hook as well (`register_shutdown_hook`). A library installs no signal
//! handler: an application that ends without closing its channel calls [`FilePing::remove_own_data`].

use std::collections::hash_map::RandomState;
use std::fs;
use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::jdbc_ping2::TableStore;
use super::ping_data::{marshal, PingData};
use super::ping_table::{PingConnection, TableError};
use super::ping_text::{address_as_string, ip_from_string, ip_to_string, uuid_from_string};
use super::{handle_ping, millis, Answers, Discovery, DiscoveryEvent, Responses};
use crate::conf::ProtocolConfig;
use crate::protocols::MemberAddress;
use crate::stack::{BoxFuture, BuildError, Event, Protocol, ProtocolClass, ProtocolContext};
use crate::util::name_cache;
use crate::wire::address::Address;
use crate::wire::header::{HeaderValue, PingHeader, PING_GET_MBRS_REQ, PING_GET_MBRS_RSP};
use crate::wire::message::{self, Message, Payload};
use crate::wire::view::View;

/// The class name a stack configuration means by `FILE_PING`.
pub const FILE_PING: &str = "org.jgroups.protocols.FILE_PING";

const SUFFIX: &str = ".list";

/// The `@Property` attributes of `FILE_PING`, and `Discovery.break_on_coord_rsp`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilePingConfig {
    /// `location`: the shared directory, `/tmp/jgroups` by default.
    pub location: PathBuf,
    /// `remove_old_coords_on_view_change`: a new coordinator removes the old one's data.
    pub remove_old_coords_on_view_change: bool,
    /// `remove_all_data_on_view_change`: a new coordinator removes all data but its own view's.
    pub remove_all_data_on_view_change: bool,
    /// `info_writer_max_writes_after_view`: how many times the coordinator writes again after a view change.
    pub info_writer_max_writes_after_view: i32,
    /// `info_writer_sleep_time`: each of those writes waits a random time up to this, a second at least.
    pub info_writer_sleep_time: Duration,
    /// `write_data_on_find`: a coordinator that a later discovery finds missing from the store writes itself again.
    pub write_data_on_find: bool,
    /// `register_shutdown_hook`, kept as read; see the module documentation.
    pub register_shutdown_hook: bool,
    /// `update_store_on_view_change`: the coordinator writes on every view change, not only when a member left.
    pub update_store_on_view_change: bool,
    /// `Discovery.stagger_timeout`: the answers to a `GET_MBRS_REQ` are spread over this time, as `TCPPING`'s are.
    pub stagger_timeout: Duration,
    /// `break_on_coord_rsp`: a coordinator's entry completes the first discovery.
    pub break_on_coord_rsp: bool,
}

impl Default for FilePingConfig {
    fn default() -> FilePingConfig {
        FilePingConfig {
            location: PathBuf::from("/tmp/jgroups"),
            remove_old_coords_on_view_change: false,
            remove_all_data_on_view_change: false,
            info_writer_max_writes_after_view: 2,
            info_writer_sleep_time: Duration::from_millis(10_000),
            write_data_on_find: false,
            register_shutdown_hook: true,
            update_store_on_view_change: true,
            break_on_coord_rsp: true,
            stagger_timeout: Duration::ZERO,
        }
    }
}

pub(super) fn attribute<T: std::str::FromStr>(config: &ProtocolConfig, name: &str, value: &mut T) -> Result<(), BuildError> {
    if let Some(v) = config.get(name) {
        *value = v.trim().parse().map_err(|_| BuildError(format!("{}: invalid {name}: {v:?}", config.name)))?;
    }
    Ok(())
}

impl FilePingConfig {
    /// Sets what `config` has an attribute for.
    pub fn apply(&mut self, config: &ProtocolConfig) -> Result<(), BuildError> {
        if let Some(v) = config.get("location") {
            self.location = PathBuf::from(v);
        }
        attribute(config, "remove_old_coords_on_view_change", &mut self.remove_old_coords_on_view_change)?;
        attribute(config, "remove_all_data_on_view_change", &mut self.remove_all_data_on_view_change)?;
        attribute(config, "info_writer_max_writes_after_view", &mut self.info_writer_max_writes_after_view)?;
        let mut sleep = self.info_writer_sleep_time.as_millis() as u64;
        attribute(config, "info_writer_sleep_time", &mut sleep)?;
        self.info_writer_sleep_time = Duration::from_millis(sleep);
        attribute(config, "write_data_on_find", &mut self.write_data_on_find)?;
        attribute(config, "register_shutdown_hook", &mut self.register_shutdown_hook)?;
        attribute(config, "update_store_on_view_change", &mut self.update_store_on_view_change)?;
        if let Some(v) = millis(config, "stagger_timeout").map_err(|e| BuildError(format!("{}: {e}", config.name)))? {
            self.stagger_timeout = v;
        }
        attribute(config, "break_on_coord_rsp", &mut self.break_on_coord_rsp)
    }

    /// The defaults with the attributes of `config`.
    pub fn from_protocol_config(config: &ProtocolConfig) -> Result<FilePingConfig, BuildError> {
        let mut out = FilePingConfig::default();
        out.apply(config)?;
        Ok(out)
    }
}

/// The methods of `FILE_PING` and `JDBC_PING2` a subclass overrides. A default calls the protocol's own
/// `default_*` method, which is `super`.
pub trait PingHooks: Send + Sync + 'static {
    /// `Protocol.addr(Address)`/`setAddress`: the address the protocol writes as its own, given the channel's.
    fn address(&self, local: Address) -> Address {
        local
    }

    /// `init()`: makes the store ready.
    fn start<'a>(&'a self, ping: &'a FilePing) -> BoxFuture<'a, Result<(), BuildError>> {
        Box::pin(ping.default_start())
    }

    /// `handleView(new_view, old_view, coord_changed)`.
    fn handle_view<'a>(&'a self, ping: &'a FilePing, view: &'a View, old: Option<&'a View>, coord_changed: bool) -> BoxFuture<'a, ()> {
        Box::pin(ping.default_handle_view(view, old, coord_changed))
    }

    /// `findMembers(members, initial_discovery, responses)`, for every member of `cluster`.
    fn find_members<'a>(&'a self, ping: &'a FilePing, cluster: &'a str, initial_discovery: bool) -> BoxFuture<'a, Responses> {
        Box::pin(ping.default_find_members(cluster, initial_discovery))
    }

    /// `write(list, clustername)`.
    fn write<'a>(&'a self, ping: &'a FilePing, list: &'a [PingData], cluster: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(ping.default_write(list, cluster))
    }

    /// `remove(clustername, address)`.
    fn remove<'a>(&'a self, ping: &'a FilePing, cluster: &'a str, address: &'a Address) -> BoxFuture<'a, ()> {
        Box::pin(ping.default_remove(cluster, address))
    }

    /// `removeAll(clustername)`.
    fn remove_all<'a>(&'a self, ping: &'a FilePing, cluster: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(ping.default_remove_all(cluster))
    }

    /// `isInfoWriterRunning()`.
    fn is_info_writer_running(&self, ping: &FilePing) -> bool {
        ping.default_is_info_writer_running()
    }

    /// `JDBC_PING2.writeToDB(data, clustername)`.
    fn write_to_db<'a>(&'a self, ping: &'a FilePing, data: &'a PingData, cluster: &'a str) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(ping.default_write_to_db(data, cluster))
    }

    /// `JDBC_PING2.insert(connection, data, clustername)`.
    fn insert<'a>(
        &'a self, ping: &'a FilePing, connection: &'a mut dyn PingConnection, data: &'a PingData, cluster: &'a str,
    ) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(ping.default_insert(connection, data, cluster))
    }

    /// `JDBC_PING2.delete(connection, clustername, address)`.
    fn delete<'a>(
        &'a self, ping: &'a FilePing, connection: &'a mut dyn PingConnection, cluster: &'a str, address: &'a Address,
    ) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(ping.default_delete(connection, cluster, address))
    }

    /// What JGroups logs and carries on from: a store that cannot be read or written. Nothing by default.
    fn error(&self, _what: &str, _error: &str) {}
}

/// JGroups's own behaviour.
pub(super) struct NoHooks;

impl PingHooks for NoHooks {}

/// Where the data is.
pub(super) enum Store {
    Files,
    Table(Box<TableStore>),
}

#[derive(Default)]
struct State {
    cluster: Option<Arc<str>>,
    view: Option<View>,
    is_coord: bool,
    is_server: bool,
    leaving: bool,
    /// The members whose physical address this protocol handed to the transport. With the view's members they are
    /// what `GET_LOGICAL_PHYSICAL_MAPPINGS` answers.
    learned: Vec<Address>,
    info_writer: Option<InfoWriter>,
}

impl State {
    /// What a `GET_MBRS_REQ` is answered from.
    fn answers(&self, local: &Address) -> Answers {
        // `is_server` is `members` not being empty
        let members = match &self.view {
            Some(view) if self.is_server && view.contains_member(local) => view.members.clone(),
            _ => Vec::new(),
        };
        Answers { members, is_coord: self.is_coord, ..Answers::default() }
    }
}

struct InfoWriter {
    cancel: watch::Sender<bool>,
    task: JoinHandle<()>,
}

/// `FILE_PING`, and `JDBC_PING2` when its store is a table.
pub struct FilePing {
    context: ProtocolContext,
    config: FilePingConfig,
    pub(super) store: Store,
    pub(super) hooks: Arc<dyn PingHooks>,
    local: MemberAddress,
    state: Mutex<State>,
    /// `JDBC_PING2.lock`: delete and insert of one row must not interleave.
    pub(super) lock: tokio::sync::Mutex<()>,
    pub(super) reads: AtomicU64,
    pub(super) writes: AtomicU64,
    me: Weak<FilePing>,
}

/// The protocol `FILE_PING` with these settings; the attributes a stack configuration gives it override them.
pub fn class(config: FilePingConfig) -> ProtocolClass {
    class_with_hooks(FILE_PING, config, Arc::new(NoHooks))
}

/// A subclass of `FILE_PING`, under the class name `name`.
pub fn class_with_hooks(name: &str, config: FilePingConfig, hooks: Arc<dyn PingHooks>) -> ProtocolClass {
    ProtocolClass::discovery(name, move |attributes, context| {
        let mut config = config.clone();
        config.apply(attributes)?;
        Ok(FilePing::new(context.clone(), config, Store::Files, hooks.clone()))
    })
}

impl FilePing {
    pub(super) fn new(context: ProtocolContext, config: FilePingConfig, store: Store, hooks: Arc<dyn PingHooks>) -> Arc<FilePing> {
        let local = MemberAddress::new(hooks.address(context.local_address()), context.transport().local_address().clone());
        Arc::new_cyclic(|me| FilePing {
            context,
            config,
            store,
            hooks,
            local,
            state: Mutex::default(),
            lock: tokio::sync::Mutex::new(()),
            reads: AtomicU64::new(0),
            writes: AtomicU64::new(0),
            me: me.clone(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The settings shared by both protocols.
    pub fn config(&self) -> &FilePingConfig {
        &self.config
    }

    /// The protocol's place in its stack.
    pub fn context(&self) -> &ProtocolContext {
        &self.context
    }

    /// The address the protocol writes as its own.
    pub fn local_address(&self) -> Address {
        self.local.logical()
    }

    /// The cluster the channel connects to, once it does.
    pub fn cluster_name(&self) -> Option<Arc<str>> {
        self.state().cluster.clone()
    }

    /// The last view.
    pub fn view(&self) -> Option<View> {
        self.state().view.clone()
    }

    /// Whether this member coordinates the last view.
    pub fn is_coord(&self) -> bool {
        self.state().is_coord
    }

    /// How often the store was read.
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }

    /// How often the store was written.
    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::Relaxed)
    }

    fn physical(&self) -> Address {
        self.local.physical()
    }

    /// `addDiscoveryResponseToCaches`: the member's logical name and where it is reached.
    pub async fn add_to_caches(&self, member: &Address, logical_name: Option<&str>, physical: Option<&Address>) {
        if let Some(name) = logical_name {
            name_cache::add(member, name);
        }
        let Some(physical) = physical else { return };
        self.context.transport().remember_physical(member.clone(), physical.clone()).await;
        let mut state = self.state();
        if !state.learned.contains(member) {
            state.learned.push(member.clone());
        }
    }

    // ------------------------------- the view -------------------------------

    /// `down(VIEW_CHANGE)` from here on: takes `view` as the current one and calls
    /// [`handle_view`](PingHooks::handle_view).
    pub async fn handle_view(&self, view: &View, old: Option<&View>, coord_changed: bool) {
        {
            let mut state = self.state();
            state.is_coord = view.coord() == Some(&self.local.logical());
            state.view = Some(view.clone());
        }
        self.hooks.handle_view(self, view, old, coord_changed).await;
    }

    /// `FILE_PING.handleView`.
    pub async fn default_handle_view(&self, view: &View, old: Option<&View>, coord_changed: bool) {
        let Some(cluster) = self.cluster_name() else { return };
        if self.is_coord() {
            if self.config.remove_all_data_on_view_change {
                self.hooks.remove_all(self, &cluster).await;
            } else if self.config.remove_old_coords_on_view_change
                && let Some(old_coord) = old.and_then(View::creator)
            {
                self.hooks.remove(self, &cluster, old_coord).await;
            }
            let left = View::diff(old, view).1;
            if coord_changed || self.config.update_store_on_view_change || !left.is_empty() {
                self.write_all(&left).await;
                if self.config.remove_all_data_on_view_change || self.config.remove_old_coords_on_view_change {
                    self.start_info_writer();
                }
            }
        } else if coord_changed {
            self.hooks.remove(self, &cluster, &self.local.logical()).await;
        }
    }

    /// `writeAll(excluded_mbrs)`: writes what is known of every member but `excluded`.
    pub async fn write_all(&self, excluded: &[Address]) {
        let (cluster, view, mut members) = {
            let state = self.state();
            (state.cluster.clone(), state.view.clone(), state.learned.clone())
        };
        let Some(cluster) = cluster else { return };
        for member in view.iter().flat_map(|v| &v.members).chain([&self.local.logical()]) {
            if !members.contains(member) {
                members.push(member.clone());
            }
        }
        members.sort_by(Address::compare_to);
        let mut list = Vec::with_capacity(members.len());
        for member in members {
            let out_of_view = self.config.update_store_on_view_change && view.as_ref().is_some_and(|v| !v.contains_member(&member));
            if out_of_view || excluded.contains(&member) {
                continue;
            }
            let physical = if self.local.is(&member) { Some(self.physical()) } else { self.context.transport().cached_physical(&member).await };
            let Some(physical) = physical else { continue };
            let coord = self.local.is(&member);
            let name = name_cache::get(&member);
            list.push(PingData::full(Some(member), true, name.as_deref(), Some(physical)).coord(coord));
        }
        self.hooks.write(self, &list, &cluster).await;
    }

    /// `writeInfo()`: the coordinator writes the store again.
    pub async fn write_info(&self) {
        if self.is_coord() {
            self.write_all(&[]).await;
        }
    }

    /// `startInfoWriter()`: unless one runs, a task that writes the store
    /// [`info_writer_max_writes_after_view`](FilePingConfig::info_writer_max_writes_after_view) times, once at least.
    pub fn start_info_writer(&self) {
        let mut state = self.state();
        if state.info_writer.as_ref().is_some_and(|w| !w.task.is_finished()) {
            return;
        }
        let (cancel, mut cancelled) = watch::channel(false);
        let writes = self.config.info_writer_max_writes_after_view;
        let sleep = self.config.info_writer_sleep_time;
        let me = self.me.clone();
        let task = tokio::spawn(async move {
            // `InfoWriter.nextInterval` gives 0 at once when no write is allowed: the first run is immediate
            let mut delay = if writes <= 0 { Duration::ZERO } else { interval(sleep) };
            for _ in 0..writes.max(1) {
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    _ = cancelled.changed() => return,
                }
                let Some(ping) = me.upgrade() else { return };
                ping.write_all(&[]).await;
                delay = interval(sleep);
            }
        });
        state.info_writer = Some(InfoWriter { cancel, task });
    }

    /// Whether the info writer still has writes to make.
    pub fn default_is_info_writer_running(&self) -> bool {
        self.state().info_writer.as_ref().is_some_and(|w| !w.task.is_finished())
    }

    /// Ends the info writer and waits for a write it is making.
    async fn stop_info_writer(&self) {
        let writer = self.state().info_writer.take();
        if let Some(writer) = writer {
            let _ = writer.cancel.send(true);
            let _ = writer.task.await;
        }
    }

    /// Removes this member's data, as `stop()` and JGroups's shutdown hook do.
    pub async fn remove_own_data(&self) {
        if let Some(cluster) = self.cluster_name() {
            self.hooks.remove(self, &cluster, &self.local.logical()).await;
        }
    }

    // ------------------------------- discovery -------------------------------

    /// `FILE_PING.findMembers`.
    pub async fn default_find_members(&self, cluster: &str, initial_discovery: bool) -> Responses {
        let break_on_coord = initial_discovery && self.config.break_on_coord_rsp;
        let mut responses = Responses::new(0, break_on_coord);
        match &self.store {
            Store::Files => self.read_files(cluster, &mut responses).await,
            Store::Table(_) => self.read_table(cluster, &mut responses).await,
        }
        let physical = self.physical();
        if responses.is_empty() {
            let name = name_cache::get(&self.local.logical());
            let data = PingData::full(Some(self.local.logical()), true, name.as_deref(), Some(physical)).coord(self.is_coord());
            self.hooks.write(self, std::slice::from_ref(&data), cluster).await;
            return responses;
        }
        if !initial_discovery {
            // `handleDiscoveryResponse(data, data.sender)`
            let found: Vec<PingData> = responses.iter().cloned().collect();
            for data in found {
                if let Some(member) = data.sender.clone() {
                    self.add_to_caches(&member, data.logical_name.as_deref(), data.physical_addr.as_ref()).await;
                    responses.add_response(data, true);
                }
            }
        }
        let own = responses.iter().find(|d| d.sender.as_ref() == Some(&self.local.logical()));
        let own_is_coord = own.is_some_and(PingData::is_coord);
        if own.is_some_and(|d| d.physical_addr.as_ref() == Some(&physical)) {
            if own_is_coord && initial_discovery {
                responses = Responses::new(0, break_on_coord);
            }
        } else {
            self.send_discovery_response(&responses, physical).await;
        }
        let removes = self.config.remove_all_data_on_view_change || self.config.remove_old_coords_on_view_change;
        if self.config.write_data_on_find
            && removes
            && !initial_discovery
            && self.is_coord()
            && !own_is_coord
            && !self.hooks.is_info_writer_running(self)
        {
            // a coordinator of another partition may have removed this one's data
            self.write_all(&[]).await;
        }
        responses
    }

    /// `sendDiscoveryResponse` without a destination: tells every member whose address is known where this one is.
    pub async fn send_discovery_response(&self, found: &Responses, physical: Address) {
        let (is_server, is_coord, members) = {
            let state = self.state();
            let mut members = state.learned.clone();
            members.extend(state.view.iter().flat_map(|v| &v.members).cloned());
            (state.is_server, state.is_coord, members)
        };
        let name = name_cache::get(&self.local.logical());
        let data = PingData::full(Some(self.local.logical()), is_server, name.as_deref(), Some(physical.clone())).coord(is_coord);
        let mut payload = Vec::new();
        marshal(std::slice::from_ref(&data), &mut payload);
        let mut msg = Message::bytes(None, payload);
        msg.src = Some(self.local.logical());
        msg.set_flag(message::FLAG_OOB);
        msg.set_flag(message::FLAG_DONT_BUNDLE);
        msg.put_header(self.context.id(), HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_RSP)));

        let transport = self.context.transport();
        let mut targets: Vec<Address> = found.iter().filter_map(|d| d.physical_addr.clone()).collect();
        for member in members.iter().filter(|m| !self.local.is(m)) {
            targets.extend(transport.cached_physical(member).await);
        }
        let mut sent = vec![physical];
        let msg = Arc::new(msg);
        for target in targets {
            if sent.contains(&target) {
                continue;
            }
            // as `TP` does, without holding the caller: connecting to a member that is gone takes long
            let (transport, hooks, msg, to) = (transport.clone(), self.hooks.clone(), msg.clone(), target.clone());
            tokio::spawn(async move {
                if let Err(e) = transport.send_wire(Some(&to), &msg).await {
                    hooks.error("failed sending a discovery response", &e.to_string());
                }
            });
            sent.push(target);
        }
    }

    /// `findMembers(members, false)` for the transport: reads the store, and if it has one of `members` tells the
    /// members it names where this one is, as `findMembers` does when asked about others.
    async fn find_addresses(&self, members: Vec<Address>) {
        let Some(cluster) = self.cluster_name() else { return };
        if members.iter().all(|m| self.local.is(m)) || self.state().leaving {
            return;
        }
        let found = self.hooks.find_members(self, &cluster, false).await;
        let physical = self.physical();
        // with no entry of its own, or a stale one, the read has announced this member already
        let announced = !found.iter().any(|d| d.sender.as_ref() == Some(&self.local.logical()) && d.physical_addr.as_ref() == Some(&physical));
        if !announced && found.iter().any(|d| d.sender.as_ref().is_some_and(|s| members.contains(s))) {
            self.send_discovery_response(&found, physical).await;
        }
    }

    // ------------------------------- the store -------------------------------

    /// `init()`: the directory, or the table and the stored procedure.
    pub async fn default_start(&self) -> Result<(), BuildError> {
        match &self.store {
            Store::Files => {
                let location = self.config.location.clone();
                blocking(move || create_root_dir(&location)).await
            }
            Store::Table(_) => self.create_schema().await.map_err(|e| BuildError(e.0)),
        }
    }

    /// `write(list, clustername)`.
    pub async fn default_write(&self, list: &[PingData], cluster: &str) {
        match &self.store {
            Store::Files => self.write_file(list, cluster).await,
            Store::Table(_) => self.write_table(list, cluster).await,
        }
    }

    /// `remove(clustername, address)`.
    pub async fn default_remove(&self, cluster: &str, address: &Address) {
        match &self.store {
            Store::Files => {
                let file = self.config.location.join(cluster).join(filename(address));
                let removed = blocking(move || match fs::remove_file(file) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
                    _ => Ok(()),
                })
                .await;
                if let Err(e) = removed {
                    self.hooks.error("failed to delete a file", &e.to_string());
                }
            }
            Store::Table(_) => self.remove_from_table(cluster, address).await,
        }
    }

    /// `removeAll(clustername)`.
    pub async fn default_remove_all(&self, cluster: &str) {
        match &self.store {
            Store::Files => {
                let dir = self.config.location.join(cluster);
                blocking(move || {
                    for file in list_files(&dir) {
                        let _ = fs::remove_file(file);
                    }
                })
                .await;
            }
            Store::Table(_) => self.clear_table(cluster).await,
        }
    }

    async fn write_file(&self, list: &[PingData], cluster: &str) {
        let dir = self.config.location.join(cluster);
        let file = dir.join(filename(&self.local.logical()));
        let text = write_text(list);
        let written = blocking(move || {
            let _ = fs::create_dir(&dir);
            fs::write(&file, text).inspect_err(|_| {
                let _ = fs::remove_file(&file);
            })
        })
        .await;
        match written {
            Ok(()) => {
                self.writes.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => self.hooks.error("attempt to write data failed", &e.to_string()),
        }
    }

    /// `readAll(members, clustername, responses)` of the directory.
    async fn read_files(&self, cluster: &str, responses: &mut Responses) {
        let dir = self.config.location.join(cluster);
        let (entries, unreadable) = blocking(move || {
            let _ = fs::create_dir(&dir);
            let mut entries = Vec::new();
            let mut unreadable = Vec::new();
            for file in list_files(&dir) {
                // the file may be being written: a few attempts
                let list = (0..3).find_map(|_| {
                    let list = fs::read(&file).ok().map(|bytes| read_text(&bytes)).filter(|l| !l.is_empty());
                    if list.is_none() {
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    list
                });
                match list {
                    Some(list) => entries.extend(list),
                    None => unreadable.push(file.display().to_string()),
                }
            }
            (entries, unreadable)
        })
        .await;
        for file in unreadable {
            self.hooks.error("failed reading", &file);
        }
        self.reads.fetch_add(1, Ordering::Relaxed);
        for data in entries {
            let Some(member) = data.sender.clone() else { continue };
            if !self.local.is(&member) {
                self.add_to_caches(&member, data.logical_name.as_deref(), data.physical_addr.as_ref()).await;
            }
            responses.add_response(data, true);
        }
    }
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    // the closures here do not panic
    tokio::task::spawn_blocking(work).await.expect("a file task")
}

/// `Math.max(1000, Util.random(sleep_interval))`.
fn interval(sleep: Duration) -> Duration {
    let range = (sleep.as_millis() as u64).max(1);
    let random = RandomState::new().build_hasher().finish() % range + 1;
    Duration::from_millis(random.max(1000))
}

fn create_root_dir(location: &Path) -> Result<(), BuildError> {
    if location.exists() && !location.is_dir() {
        return Err(BuildError(format!("location {} is not a directory", location.display())));
    }
    let _ = fs::create_dir_all(location);
    if location.exists() { Ok(()) } else { Err(BuildError(format!("location {} could not be accessed", location.display()))) }
}

/// The `.list` files of `dir`, none if it is not there.
fn list_files(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(dir) else { return Vec::new() };
    entries.filter_map(|e| Some(e.ok()?.path())).filter(|p| p.file_name().is_some_and(|n| n.to_string_lossy().ends_with(SUFFIX))).collect()
}

/// `addressToFilename`: the address, its logical name if it has one, and `.list`.
fn filename(member: &Address) -> String {
    let mut name = address_as_string(member);
    if let Some(logical) = name_cache::get(member) {
        name.push('.');
        name.push_str(&logical);
    }
    name.push_str(SUFFIX);
    name.replace(['\0', '<', '>', ':', '"', '/', '|', '?', '*'], "-")
}

/// `Discovery.write(list, out)`: one `name uuid ip:port T|F` a line; an entry that lacks one of them is left out.
fn write_text(list: &[PingData]) -> String {
    let mut out = String::new();
    for data in list {
        let (Some(name), Some(member), Some(physical)) = (&data.logical_name, &data.sender, &data.physical_addr) else { continue };
        for token in [name.as_str(), &address_as_string(member), &ip_to_string(physical)] {
            out.push_str(token);
            out.push_str(" \t");
        }
        out.push_str(if data.is_coord() { "T\n" } else { "F\n" });
    }
    out
}

/// `Discovery.read(in)`: four tokens an entry. `Util.readToken` makes a character of every byte, and splits at what
/// `Character.isWhitespace` calls white space among those.
fn read_text(bytes: &[u8]) -> Vec<PingData> {
    let mut tokens = bytes
        .split(|b| matches!(b, b'\t'..=b'\r' | 0x1c..=b' '))
        .filter(|t| !t.is_empty())
        .map(|t| t.iter().map(|&b| char::from(b)).collect::<String>());
    let mut list = Vec::new();
    while let (Some(name), Some(uuid), Some(address), Some(coord)) = (tokens.next(), tokens.next(), tokens.next(), tokens.next()) {
        let member = uuid.parse::<i64>().ok().map(|low| Address::uuid(0, low)).or_else(|| uuid_from_string(&uuid));
        // `SHARED_LOOPBACK` is addressed by UUID here, where Java gives it an IP address and port
        let physical = ip_from_string(&address).or_else(|| uuid_from_string(&address));
        let (Some(member), Some(physical)) = (member, physical) else { continue };
        list.push(PingData::full(Some(member), true, Some(&name), Some(physical)).coord(coord.eq_ignore_ascii_case("t")));
    }
    list
}

impl Discovery for FilePing {
    /// The first discovery of a join is the one that stops at a coordinator.
    fn find_members<'a>(&'a self, cluster_name: &'a str, break_on_coord_rsp: bool, _timeout: Duration) -> BoxFuture<'a, Responses> {
        // weak: the transport keeps the finder
        let me = self.me.clone();
        self.context.transport().set_address_finder(Arc::new(move |members| {
            let me = me.clone();
            Box::pin(async move {
                if let Some(ping) = me.upgrade() {
                    ping.find_addresses(members).await;
                }
            })
        }));
        self.hooks.find_members(self, cluster_name, break_on_coord_rsp)
    }
}

impl Protocol for FilePing {
    fn set_address(&self, local: &Address, physical: &Address) {
        self.local.set(&self.hooks.address(local.clone()), physical);
        *self.state() = State::default();
    }

    fn passes_up(&self, msg: &Message) -> bool {
        msg.get_header(self.context.id()).is_none()
    }

    fn passes_down(&self, _msg: &Message) -> bool {
        true
    }

    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        let header = match msg.get_header(self.context.id()) {
            Some(HeaderValue::Ping(header)) => header.clone(),
            _ => return Box::pin(std::future::ready(Some((sender, msg)))),
        };
        Box::pin(async move {
            let (cluster, leaving, answers) = {
                let state = self.state();
                let mut answers = state.answers(&self.local.logical());
                let window = self.config.stagger_timeout;
                answers.stagger = (!window.is_zero()).then(|| (self.context.transport().clone(), window));
                (state.cluster.clone(), state.leaving, answers)
            };
            // a leaving member answers nobody, or it could be merged back
            if leaving || !matches!(header.kind, PING_GET_MBRS_REQ | PING_GET_MBRS_RSP) {
                return None;
            }
            let payload = match &msg.payload {
                Payload::Bytes { array: Some(b), offset, length } => &b[*offset..*offset + *length],
                _ => &[][..],
            };
            let transport = self.context.transport();
            let event = handle_ping(
                &**transport,
                &header,
                payload,
                &sender,
                &self.local.logical(),
                transport.local_address(),
                cluster.as_deref().unwrap_or_default(),
                &answers,
                self.context.id(),
            )
            .await;
            if let DiscoveryEvent::Response(list) | DiscoveryEvent::RequestAnswered(list) | DiscoveryEvent::RequestIgnored(list) = event {
                for data in list {
                    if let Some(member) = &data.sender {
                        self.add_to_caches(member, data.logical_name.as_deref(), data.physical_addr.as_ref()).await;
                    }
                }
            }
            None
        })
    }

    fn event<'a>(&'a self, event: &'a Event) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            match event {
                Event::Connect(cluster) => {
                    let mut state = self.state();
                    state.cluster = Some(cluster.as_str().into());
                    state.leaving = false;
                }
                Event::Disconnect => self.state().leaving = true,
                Event::ViewChange { view, .. } => {
                    let (old, was_coord) = {
                        let mut state = self.state();
                        state.is_server = true;
                        (state.view.clone(), state.is_coord)
                    };
                    let is_coord = view.coord() == Some(&self.local.logical());
                    self.handle_view(view, old.as_ref(), was_coord != is_coord).await;
                }
            }
        })
    }

    fn start<'a>(&'a self) -> BoxFuture<'a, Result<(), BuildError>> {
        self.hooks.start(self)
    }

    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.stop_info_writer().await;
            self.remove_own_data().await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_named_as_jgroups_names_it() {
        let recorded = include_str!("../../../tests/file_ping/file_ping.expected");
        let want = |key: &str| {
            let line = recorded.lines().find_map(|l| l.strip_prefix(key)?.strip_prefix(" = ")).expect(key);
            line.replace("\\\\", "\\")
        };
        // the recording's members, with addresses no other test names
        let member = |n| Address::uuid(n, 7);
        name_cache::add(&member(1), "A");
        name_cache::add(&member(2), "n<a>:\"/\\|?*me");
        for (n, key) in [(1, "filename.plain"), (2, "filename.special"), (3, "filename.nameless")] {
            assert_eq!(filename(&member(n)), want(key).replacen("-0000-000000000000", "-0000-000000000007", 1), "{key}");
        }
    }

    // `Discovery.is_server`: false until `BECOME_SERVER`, which follows the first view.
    #[test]
    fn a_member_is_a_server_once_it_has_a_view() {
        let local = Address::uuid(1, 7);
        let mut state = State::default();
        assert!(state.answers(&local).members.is_empty(), "no view yet");
        state.is_server = true;
        state.view = Some(View::create(local.clone(), 1, vec![local.clone()]));
        assert_eq!(state.answers(&local).members, [local]);
    }

    #[test]
    fn an_info_writer_interval_is_at_least_a_second_and_at_most_the_sleep_time() {
        for _ in 0..100 {
            let got = interval(Duration::from_secs(10));
            assert!(got >= Duration::from_secs(1) && got <= Duration::from_secs(10), "{got:?}");
        }
        assert_eq!(interval(Duration::ZERO), Duration::from_secs(1));
    }
}
