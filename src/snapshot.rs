use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use shvclient::ClientCommandSender;
use shvclient::clientapi::RpcCall;
use shvproto::{DateTime, RpcValue};
use shvrpc::journalentry::JournalEntry;
use shvrpc::journalrw::{GetLog2Params, GetLog2Since, Log2Reader};
use shvrpc::metamethod::AccessLevel;
use shvrpc::rpc::{Glob, ShvRI};
use shvrpc::util::strip_prefix_path;
use tokio::sync::Semaphore;

use crate::sites::{ParsedNotification, SiteInfo, SnapshotSource, SubHpInfo};

pub(crate) type SnapshotEntries = BTreeMap<(String, String, String), JournalEntry>;

#[derive(Default)]
pub(crate) enum SiteSnapshot {
    #[default]
    Invalid,
    Initializing(SnapshotEntries),
    Ready(SnapshotEntries),
}

#[derive(Clone, Copy)]
pub(crate) enum SnapshotFetchState {
    Invalid,
    Fetching,
    Ready,
}

impl SnapshotFetchState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::Fetching => "fetching",
            Self::Ready => "ready",
        }
    }
}

pub(crate) struct SnapshotFetchInfo {
    pub(crate) state: SnapshotFetchState,
    pub(crate) attempts: i64,
    pub(crate) last_error: Option<String>,
}

impl Default for SnapshotFetchInfo {
    fn default() -> Self {
        Self {
            state: SnapshotFetchState::Invalid,
            attempts: 0,
            last_error: None,
        }
    }
}

impl SnapshotFetchInfo {
    pub(crate) fn begin_fetch(&mut self) {
        self.state = SnapshotFetchState::Fetching;
        self.attempts = 0;
        self.last_error = None;
    }

    fn record_attempt(&mut self) {
        self.attempts = self.attempts.saturating_add(1);
    }

    fn record_error(&mut self, error: String) {
        self.last_error = Some(error);
    }

    pub(crate) fn invalidate(&mut self) {
        self.state = SnapshotFetchState::Invalid;
    }

    pub(crate) fn mark_ready(&mut self) {
        self.state = SnapshotFetchState::Ready;
        self.last_error = None;
    }
}

impl SiteSnapshot {
    pub(crate) fn is_ready(&self) -> bool {
        matches!(self, Self::Ready(_))
    }

    pub(crate) fn upsert_record(&mut self, entry: JournalEntry) {
        match self {
            Self::Initializing(entries) | Self::Ready(entries) => insert(entries, entry),
            Self::Invalid => (),
        }
    }

    pub(crate) fn finalize(&mut self, mut entries: SnapshotEntries) -> Option<&SnapshotEntries> {
        let Self::Initializing(buffered) = self else {
            return None;
        };
        entries.append(buffered);
        if let Some(timestamp) = entries.values().map(|entry| entry.epoch_msec).max() {
            for entry in entries.values_mut() {
                entry.epoch_msec = timestamp;
            }
        }
        *self = Self::Ready(entries);
        let Self::Ready(entries) = self else { unreachable!() };
        Some(entries)
    }
}

fn insert(entries: &mut SnapshotEntries, entry: JournalEntry) {
    entries.insert((entry.path.clone(), entry.signal.clone(), entry.source.clone()), entry);
}

#[repr(i32)]
enum SnapshotParam {
    Time = 1,
    Filter = 2,
}

// Snapshot row keys differ from the log3 record keys.
#[repr(i32)]
enum SnapshotField {
    Timestamp = 1,
    Path = 3,
    Signal = 4,
    Source = 5,
    Value = 6,
    UserId = 7,
    Repeat = 8,
}

pub(crate) fn snapshot_filter(param: &RpcValue) -> Result<Option<Glob>, String> {
    if param.is_null() {
        return Ok(None);
    }
    let param = shvproto::IMap::try_from(param)?;
    if param.contains_key(&(SnapshotParam::Time as i32)) {
        return Err("getSnapshot only supports the current snapshot; Time is not supported".into());
    }
    param.get(&(SnapshotParam::Filter as i32)).filter(|ri| !ri.is_null())
        .map(|ri| ShvRI::try_from(ri)?.to_glob())
        .transpose()
}

pub(crate) fn snapshot_entries_for_path<'a>(
    entries: &'a SnapshotEntries,
    path_prefix: &'a str,
) -> impl Iterator<Item = (&'a str, &'a JournalEntry)> {
    entries.values().filter_map(move |entry| {
        Some((strip_prefix_path(&entry.path, path_prefix)?, entry))
    })
}

pub(crate) fn snapshot_to_rpcvalue(
    entries: &SnapshotEntries,
    path_prefix: &str,
    filter: Option<&Glob>,
) -> RpcValue {
    snapshot_entries_for_path(entries, path_prefix).filter_map(|(path, entry)| {
        if filter.is_some_and(|filter| {
            !ShvRI::from_path_method_signal(path, &entry.source, Some(&entry.signal))
                .is_ok_and(|ri| filter.match_shv_ri(&ri))
        }) {
            return None;
        }
        let mut row = shvproto::IMap::new();
        row.insert(SnapshotField::Timestamp as i32, DateTime::from_epoch_msec(entry.epoch_msec).into());
        if !path.is_empty() {
            row.insert(SnapshotField::Path as i32, path.into());
        }
        if entry.signal != "chng" {
            row.insert(SnapshotField::Signal as i32, entry.signal.clone().into());
        }
        if entry.source != "get" {
            row.insert(SnapshotField::Source as i32, entry.source.clone().into());
        }
        row.insert(SnapshotField::Value as i32, entry.value.clone());
        if !entry.user_id.is_empty() {
            row.insert(SnapshotField::UserId as i32, entry.user_id.clone().into());
        }
        if entry.repeat {
            row.insert(SnapshotField::Repeat as i32, true.into());
        }
        Some(RpcValue::from(row))
    }).collect::<Vec<_>>().into()
}

pub(crate) fn notification_entry(notification: ParsedNotification, timestamp: DateTime) -> JournalEntry {
    JournalEntry {
        epoch_msec: timestamp.epoch_msec(),
        epoch_msec_orig: None,
        path: notification.property_path,
        signal: notification.signal,
        source: if notification.source.is_empty() { "get".into() } else { notification.source },
        value: notification.param,
        access_level: AccessLevel::Read as i32,
        short_time: -1,
        user_id: notification.user_id.unwrap_or_default(),
        repeat: false,
        provisional: false,
    }
}

fn parse_snapshot(value: RpcValue, timestamp_if_missing: DateTime) -> Result<SnapshotEntries, String> {
    let rows = <Vec<RpcValue>>::try_from(value)?;
    let mut entries = SnapshotEntries::new();
    for row in rows {
        let row = shvproto::IMap::try_from(row)?;
        let timestamp = row.get(&(SnapshotField::Timestamp as i32))
            .map(DateTime::try_from)
            .transpose()?
            .unwrap_or(timestamp_if_missing);
        let string_field = |field: SnapshotField, default: &str| -> Result<String, String> {
            row.get(&(field as i32)).map_or_else(|| Ok(default.into()), String::try_from)
        };
        let entry = JournalEntry {
            epoch_msec: timestamp.epoch_msec(),
            epoch_msec_orig: None,
            path: string_field(SnapshotField::Path, "")?,
            signal: string_field(SnapshotField::Signal, "chng")?,
            source: string_field(SnapshotField::Source, "get")?,
            value: row.get(&(SnapshotField::Value as i32)).cloned().unwrap_or_else(RpcValue::null),
            access_level: AccessLevel::Read as i32,
            short_time: -1,
            user_id: string_field(SnapshotField::UserId, "")?,
            repeat: row.get(&(SnapshotField::Repeat as i32)).map_or(Ok(false), bool::try_from)?,
            provisional: false,
        };
        insert(&mut entries, entry);
    }
    Ok(entries)
}

fn parse_app_history_snapshot(value: RpcValue) -> Result<SnapshotEntries, String> {
    let timestamp = value
        .meta
        .as_ref()
        .and_then(|meta| meta.get("dateTime"))
        .ok_or("App history snapshot has no dateTime metadata")?;
    let timestamp = DateTime::try_from(timestamp)?;
    let values = shvproto::Map::try_from(value)?;
    let rows = values.into_iter().map(|(path, value)| {
        let mut row = shvproto::IMap::new();
        row.insert(SnapshotField::Timestamp as i32, timestamp.into());
        if !path.is_empty() {
            row.insert(SnapshotField::Path as i32, path.into());
        }
        row.insert(SnapshotField::Value as i32, value);
        RpcValue::from(row)
    }).collect::<Vec<_>>();
    parse_snapshot(rows.into(), timestamp)
}

#[derive(Clone)]
pub(crate) struct SnapshotPaths {
    snapshot: String,
    getlog: String,
    source: SnapshotSource,
}

impl SnapshotPaths {
    pub(crate) fn new(site: &str, info: &SiteInfo, sub_hp: &SubHpInfo) -> Self {
        let suffix = shvrpc::util::strip_prefix_path(site, &info.sub_hp).expect("Site must be under its sub HP");
        let source = match sub_hp {
            SubHpInfo::Normal { .. } => info.snapshot_source,
            SubHpInfo::Legacy { .. } => SnapshotSource::GetLog,
            _ => SnapshotSource::Standard,
        };
        let getlog = if let SubHpInfo::Legacy { getlog_path } = sub_hp {
            shvrpc::join_path!("shv", &info.sub_hp, getlog_path, suffix)
        } else {
            shvrpc::join_path!("shv", site)
        };
        let snapshot = match source {
            SnapshotSource::Standard => if matches!(sub_hp, SubHpInfo::Records { .. }) {
                shvrpc::join_path!("shv", &info.sub_hp, ".history", suffix)
            } else {
                shvrpc::join_path!("shv", site, ".history")
            },
            SnapshotSource::AppHistory => {
                shvrpc::join_path!("shv", site, ".app/history")
            }
            SnapshotSource::GetLog => getlog.clone(),
        };
        Self {
            snapshot,
            getlog,
            source,
        }
    }
}

async fn fetch(paths: &SnapshotPaths, client_commands: &ClientCommandSender) -> Result<SnapshotEntries, String> {
    if paths.source == SnapshotSource::GetLog {
        return fetch_getlog(paths, client_commands).await;
    }

    let timestamp = DateTime::now();
    let value = RpcCall::new(&paths.snapshot, "getSnapshot").param(shvproto::IMap::new())
        .exec(client_commands).await.map_err(|err| err.to_string())?;
    if paths.source == SnapshotSource::AppHistory {
        return parse_app_history_snapshot(value);
    }
    parse_snapshot(value, timestamp)
}

async fn fetch_getlog(paths: &SnapshotPaths, client_commands: &ClientCommandSender) -> Result<SnapshotEntries, String> {
    let params = GetLog2Params {
        since: GetLog2Since::LastEntry,
        with_snapshot: true,
        record_count_limit: i64::from(i32::MAX),
        ..Default::default()
    };
    let value = RpcCall::new(&paths.getlog, "getLog").param(params)
        .exec(client_commands).await.map_err(|err| err.to_string())?;
    let reader = Log2Reader::new(value).map_err(|err| err.to_string())?;
    let header = reader.header();
    if header.record_count_limit_hit && header.record_count != 0 {
        return Err("Snapshot getLog response hit the record count limit".into());
    }
    let mut entries = SnapshotEntries::new();
    for entry in reader {
        insert(&mut entries, entry.map_err(|err| err.to_string())?);
    }
    Ok(entries)
}

pub(crate) async fn fetch_with_retry(
    site: String,
    paths: SnapshotPaths,
    client_commands: ClientCommandSender,
    semaphore: Arc<Semaphore>,
    app_state: Arc<crate::State>,
) -> SnapshotEntries {
    let (method, path) = match paths.source {
        SnapshotSource::Standard | SnapshotSource::AppHistory => ("getSnapshot", paths.snapshot.as_str()),
        SnapshotSource::GetLog => ("getLog", paths.getlog.as_str()),
    };
    loop {
        log::debug!("[{site}] Fetching {:?} snapshot with {method} from {path}", paths.source);
        let result = {
            let _permit = semaphore.acquire().await.expect("Snapshot semaphore must be open");
            if let Some(info) = app_state.snapshot_fetch_info.lock().expect("snapshot_fetch_info lock should pass").get_mut(&site) {
                info.record_attempt();
            }
            fetch(&paths, &client_commands).await
        };
        match result {
            Ok(entries) => {
                log::debug!("[{site}] Fetched snapshot with {} entries", entries.len());
                return entries;
            }
            Err(err) => {
                if let Some(info) = app_state.snapshot_fetch_info.lock().expect("snapshot_fetch_info lock should pass").get_mut(&site) {
                    info.record_error(err.clone());
                }
                log::warn!("[{site}] Cannot fetch snapshot: {err}");
                log::debug!("[{site}] Retrying snapshot fetch in 10 seconds");
            }
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
}

#[cfg(test)]
mod tests {
    use futures::channel::mpsc::unbounded;
    use shvrpc::rpcmessage::{RpcError, RpcErrorCode};

    use super::*;
    use crate::util::testing::expect_rpc_call;

    #[test]
    fn snapshot_format_and_defaults() {
        let missing_timestamp = DateTime::from_epoch_msec(1000);
        let entries = parse_snapshot(RpcValue::from_cpon(r#"[
            i{1:d"2026-11-14T12:00:00Z", 3:"status", 5:"get", 6:1},
            i{1:d"2026-11-14T12:00:01Z", 3:"status", 6:2},
            i{1:d"2026-11-14T12:00:02Z", 3:"status", 4:"cmdlog", 5:"set", 6:3, 7:"user", 8:true},
            i{1:d"2026-11-14T12:00:03Z"},
            i{3:"noTimestamp", 6:4}
        ]"#).unwrap(), missing_timestamp).unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[&("status".into(), "chng".into(), "get".into())].value, 2.into());
        let command = &entries[&("status".into(), "cmdlog".into(), "set".into())];
        assert_eq!(command.value, 3.into());
        assert_eq!(command.user_id, "user");
        assert!(command.repeat);
        assert!(entries[&("".into(), "chng".into(), "get".into())].value.is_null());
        assert_eq!(entries[&("noTimestamp".into(), "chng".into(), "get".into())].epoch_msec, missing_timestamp.epoch_msec());

        for invalid in ["{}", "[1]", "[i{3:42}]", "[i{1:123}]", "[i{1:d\"2026-11-14T12:00:00Z\", 3:42}]"] {
            assert!(parse_snapshot(RpcValue::from_cpon(invalid).unwrap(), missing_timestamp).is_err(), "{invalid}");
        }
    }

    #[tokio::test]
    async fn fetch_uses_selected_snapshot_source() {
        for source in [SnapshotSource::Standard, SnapshotSource::AppHistory, SnapshotSource::GetLog] {
            let (sender, mut receiver) = unbounded();
            let sender = ClientCommandSender::from_raw(sender);
            let info = SiteInfo { name: "site".into(), site_type: "test".into(), sub_hp: "site".into(), snapshot_source: source };
            let sub_hp = SubHpInfo::Normal {
                sync_path: ".app/history".into(),
                download_chunk_size: 1,
            };
            let paths = SnapshotPaths::new("site", &info, &sub_hp);
            let driver = async {
                match source {
                    SnapshotSource::Standard => {
                        expect_rpc_call(&mut receiver, "shv/site/.history", "getSnapshot", Some(shvproto::IMap::new().into()),
                            Ok(RpcValue::from_cpon(r#"[
                                i{1:d"2026-11-14T12:00:00Z", 3:"status", 6:42}
                            ]"#).unwrap())).await;
                    }
                    SnapshotSource::AppHistory => {
                        expect_rpc_call(&mut receiver, "shv/site/.app/history", "getSnapshot", Some(shvproto::IMap::new().into()),
                            Ok(RpcValue::from_cpon(r#"<"dateTime":d"2026-11-14T12:00:00Z">{"status":42}"#).unwrap())).await;
                    }
                    SnapshotSource::GetLog => {
                        expect_rpc_call(&mut receiver, "shv/site", "getLog", Some(GetLog2Params {
                            since: GetLog2Since::LastEntry, with_snapshot: true, record_count_limit: i64::from(i32::MAX), ..Default::default()
                        }.into()), Ok(RpcValue::from_cpon(r#"[
                            [d"2026-11-14T12:00:00Z", "status", 42]
                        ]"#).unwrap())).await;
                    }
                }
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(fetch(&paths, &sender), driver)
            }).await.unwrap();
            let entries = result.unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[&("status".into(), "chng".into(), "get".into())].value, 42.into());
        }
    }

    #[tokio::test]
    async fn fetch_rejects_rpc_errors_and_incomplete_logs() {
        for error_code in [RpcErrorCode::MethodNotFound, RpcErrorCode::InternalError] {
            let (sender, mut receiver) = unbounded();
            let sender = ClientCommandSender::from_raw(sender);
            let info = SiteInfo { name: "site".into(), site_type: "test".into(), sub_hp: "site".into(), snapshot_source: SnapshotSource::Standard };
            let sub_hp = SubHpInfo::Normal {
                sync_path: ".app/history".into(),
                download_chunk_size: 1,
            };
            let paths = SnapshotPaths::new("site", &info, &sub_hp);
            let driver = async {
                expect_rpc_call(&mut receiver, "shv/site/.history", "getSnapshot", Some(shvproto::IMap::new().into()),
                    Err(RpcError::new(error_code, "error"))).await;
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(fetch(&paths, &sender), driver)
            }).await.unwrap();
            assert!(result.is_err());
        }

        let (sender, mut receiver) = unbounded();
        let sender = ClientCommandSender::from_raw(sender);
        let info = SiteInfo { name: "site".into(), site_type: "test".into(), sub_hp: "site".into(), snapshot_source: SnapshotSource::GetLog };
        let sub_hp = SubHpInfo::Normal {
            sync_path: ".app/history".into(),
            download_chunk_size: 1,
        };
        let paths = SnapshotPaths::new("site", &info, &sub_hp);
        let driver = async {
            expect_rpc_call(&mut receiver, "shv/site", "getLog", Some(GetLog2Params {
                since: GetLog2Since::LastEntry, with_snapshot: true, record_count_limit: i64::from(i32::MAX), ..Default::default()
            }.into()), Ok(RpcValue::from_cpon(r#"<"recordCount":1,"recordCountLimitHit":true>[]"#).unwrap())).await;
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(fetch(&paths, &sender), driver)
        }).await.unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn fetch_accepts_empty_snapshot_when_limit_hit() {
        let (sender, mut receiver) = unbounded();
        let sender = ClientCommandSender::from_raw(sender);
        let info = SiteInfo { name: "site".into(), site_type: "test".into(), sub_hp: "site".into(), snapshot_source: SnapshotSource::GetLog };
        let sub_hp = SubHpInfo::Normal {
            sync_path: ".app/history".into(),
            download_chunk_size: 1,
        };
        let paths = SnapshotPaths::new("site", &info, &sub_hp);
        let driver = async {
            expect_rpc_call(&mut receiver, "shv/site", "getLog", Some(GetLog2Params {
                since: GetLog2Since::LastEntry, with_snapshot: true, record_count_limit: i64::from(i32::MAX), ..Default::default()
            }.into()),
                Ok(RpcValue::from_cpon(r#"<"recordCount":0,"recordCountLimitHit":true>[]"#).unwrap())).await;
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(fetch(&paths, &sender), driver)
        }).await.unwrap();
        assert!(result.unwrap().is_empty());
    }

    #[test]
    fn snapshot_paths_for_nested_sites() {
        let info = SiteInfo { name: "site".into(), site_type: "test".into(), sub_hp: "parent".into(), snapshot_source: SnapshotSource::Standard };
        let records = SnapshotPaths::new("parent/site", &info, &SubHpInfo::Records { records: vec![] });
        assert_eq!(records.snapshot, "shv/parent/.history/site");
        let legacy = SnapshotPaths::new("parent/site", &info, &SubHpInfo::Legacy { getlog_path: ".local/history".into() });
        assert_eq!(legacy.getlog, "shv/parent/.local/history/site");
        let normal = SubHpInfo::Normal {
            sync_path: ".app/history".into(),
            download_chunk_size: 1,
        };
        let standard = SnapshotPaths::new("parent/site", &info, &normal);
        assert_eq!(standard.snapshot, "shv/parent/site/.history");
        let info = SiteInfo {
            name: "site".into(),
            site_type: "test".into(),
            sub_hp: "parent".into(),
            snapshot_source: SnapshotSource::AppHistory,
        };
        let sub_hp = SubHpInfo::Normal {
            sync_path: ".app/history".into(),
            download_chunk_size: 1,
        };
        let app_history = SnapshotPaths::new("parent/site", &info, &sub_hp);
        assert_eq!(app_history.snapshot, "shv/parent/site/.app/history");
    }
}
