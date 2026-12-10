use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::record::IMap;
use crate::sites::{SiteInfo, SitesData, SubHpInfo};
use crate::util::{dedup_channel, testing::*};
use crate::{State, records, sync::{sync_task, SyncCommand}, util::{init_logger, DedupSender}};
use futures::channel::{mpsc::{UnboundedReceiver, UnboundedSender}, oneshot};
use log::debug;
use shvclient::clientapi::ClientCommand;
use shvproto::{make_list, make_map, RpcValue};
use shvrpc::rpcframe::RpcFrame;
use shvrpc::rpcmessage::RpcError;

#[test]
fn getlog_refresh_queues_dirty_sites_until_sync_succeeds() {
    use futures::{FutureExt, StreamExt};
    use shvproto::DateTime;

    let data = super::SyncData::default();
    let (tx, mut rx) = dedup_channel();
    let now = DateTime::from_epoch_msec(1000);
    let request = |site, until| data.queue_refresh(site, until, now, &tx);
    let refresh = Some(Some(SyncCommand::SyncSite("a".into())));

    data.mark_notified("a");
    request("a", Some(DateTime::from_epoch_msec(999)));
    request("b", None);
    assert_eq!(rx.next().now_or_never(), None);

    request("a", Some(now));
    request("a", None);
    assert_eq!(rx.next().now_or_never(), refresh);
    assert_eq!(rx.next().now_or_never(), None);

    let (log_tx, _log_rx) = futures::channel::mpsc::unbounded();
    let logger = super::SyncSiteLogger::new("a", log_tx);
    data.begin_site_sync("a");
    request("a", None);
    assert_eq!(rx.next().now_or_never(), refresh);
    data.finish_sync(Err("failed".into()), &logger);
    request("a", Some(DateTime::from_epoch_msec(1001)));
    assert_eq!(rx.next().now_or_never(), refresh);
    data.begin_site_sync("a");
    data.finish_sync(Ok(()), &logger);
    request("a", None);
    assert_eq!(rx.next().now_or_never(), None);
}

#[test]
fn sync_all_preserves_notifications_received_after_start() {
    use futures::{FutureExt, StreamExt};
    use shvproto::DateTime;

    for initially_dirty in [false, true] {
        let data = super::SyncData::default();
        let (tx, mut rx) = dedup_channel();
        let (log_tx, _log_rx) = futures::channel::mpsc::unbounded();
        let logger = super::SyncSiteLogger::new("a", log_tx);
        let now = DateTime::from_epoch_msec(1000);

        if initially_dirty {
            data.mark_notified("a");
        }
        data.mark_notified("b");
        data.begin_sync_all();

        data.mark_notified("a");
        data.finish_sync(Ok(()), &logger);
        data.queue_refresh("a", None, now, &tx);
        assert_eq!(rx.next().now_or_never(), Some(Some(SyncCommand::SyncSite("a".into()))));

        data.begin_site_sync("a");
        data.finish_sync(Ok(()), &logger);
        data.queue_refresh("a", None, now, &tx);
        assert_eq!(rx.next().now_or_never(), None);
        assert!(data.is_dirty("b"));
    }
}

struct SyncTaskTestState {
    dedup_sender: DedupSender<SyncCommand>,
    sync_finished: oneshot::Receiver<()>,
    state: Arc<State>,
}

#[async_trait::async_trait]
impl TestStep<SyncTaskTestState> for SyncCommand {
    async fn exec(&self, _client_command_reciever: &mut UnboundedReceiver<ClientCommand>, _subscriptions: &mut HashMap<String, UnboundedSender<RpcFrame>>, state: &mut SyncTaskTestState) {
        let cmd = self.clone();
        debug!(target: "test-driver", "Sending SyncCommand::{cmd:?}");
        state.dedup_sender.send(cmd).expect("Sending SyncCommands should succeed");
    }
}

struct TestCase<'a> {
    name: &'static str,
    steps: &'a [Box<dyn TestStep<SyncTaskTestState>>],
    starting_files: Vec<(&'static str, &'static str)>,
    expected_file_paths: Vec<(&'static str, &'a str)>,
}

struct UseRecordsSite {
    site_path: &'static str,
    sub_hp: &'static str,
}

impl Default for UseRecordsSite {
    fn default() -> Self {
        Self { site_path: "site1", sub_hp: "site1" }
    }
}

#[async_trait::async_trait]
impl TestStep<SyncTaskTestState> for UseRecordsSite {
    async fn exec(&self, _client_command_reciever: &mut UnboundedReceiver<ClientCommand>, _subscriptions: &mut HashMap<String, UnboundedSender<RpcFrame>>, state: &mut SyncTaskTestState) {
        *state.state.sites_data.write().await = SitesData {
            sites_info: Arc::new(BTreeMap::from([
                (self.site_path.to_string(), SiteInfo{
                    name: "lol".into(),
                    site_type: "Type".to_string(),
                    sub_hp: self.sub_hp.to_owned(),
                    snapshot_source: crate::sites::SnapshotSource::Standard,
                })
            ])),
            sub_hps: Arc::new(BTreeMap::from([
                (self.sub_hp.to_string(), SubHpInfo::Records {
                    records: vec!["maintenance".to_string()],
                })
            ])),
            typeinfos: Arc::default(),
        };
    }
}

struct ExpectRecordsDb {
    site: &'static str,
    record_name: &'static str,
    expected: Vec<IMap>,
}

#[async_trait::async_trait]
impl TestStep<SyncTaskTestState> for ExpectRecordsDb {
    async fn exec(&self, _client_command_reciever: &mut UnboundedReceiver<ClientCommand>, _subscriptions: &mut HashMap<String, UnboundedSender<RpcFrame>>, state: &mut SyncTaskTestState) {
        // Finish all queued sync work before inspecting and removing the databases.
        state.dedup_sender.close_channel();
        (&mut state.sync_finished).await.expect("Sync task should finish successfully");
        let db_path = records::db_path(&state.state.config.journal_dir, self.site, self.record_name);
        assert_eq!(records::fetch_records(&db_path, 0, 10).await.unwrap(), self.expected);
        let site_db_path = records::site_db_path(&state.state.config.journal_dir, self.site);
        assert!(matches!(records::get_time_drift(&site_db_path).await.unwrap(), Some((offset, epoch_msec)) if offset > 0 && epoch_msec > 0));
        tokio::fs::remove_file(&db_path).await.ok();
        tokio::fs::remove_file(format!("{}-wal", db_path.to_string_lossy())).await.ok();
        tokio::fs::remove_file(format!("{}-shm", db_path.to_string_lossy())).await.ok();
        tokio::fs::remove_file(&site_db_path).await.ok();
        tokio::fs::remove_file(format!("{}-wal", site_db_path.to_string_lossy())).await.ok();
        tokio::fs::remove_file(format!("{}-shm", site_db_path.to_string_lossy())).await.ok();
    }
}

#[tokio::test]
async fn sync_task_test() -> std::result::Result<(), PrettyJoinError> {
    init_logger();

    static DUMMY_LOGFILE: &str = "2022-07-07T18:06:15.557Z\t809779\tAPP_START\ttrue\t\tSHV_SYS\t0\t
2022-07-07T18:06:17.784Z\t809781\tzone1/system/sig/plcDisconnected\tfalse\t\tchng\t2\t
2022-07-07T18:06:17.784Z\t809781\tzone1/zone/Zone1/plcDisconnected\tfalse\t\tchng\t2\t
2022-07-07T18:06:17.869Z\t809781\tzone1/pme/TSH1-1/switchRightCounterPermanent\t0u\t\tchng\t2\t
";

    let very_large_log_file = "2022-07-07T18:06:17.784Z\t809781\tzone1/system/sig/plcDisconnected\tfalse\t\tchng\t2\t\n".to_string().repeat(50000);
    let records_timestamp = shvproto::DateTime::from_epoch_msec(1_700_000_000_000);
    let records_record = IMap::from([
        (0, 1.into()),
        (1, records_timestamp.into()),
        (2, "some/path".into()),
        (5, 42.into()),
        (9, 0.into()),
    ]);
    let test_cases = [
        TestCase {
            name: "SyncSite: Remote and local - empty",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(Vec::<RpcValue>::new().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncSite: records fetch",
            steps: &[
                Box::new(UseRecordsSite::default()),
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.history/.records/maintenance", "span", Ok(make_list![0, 1, 1, RpcValue::null()].into()))),
                Box::new(ExpectCallParam("shv/site1/.history/.records/maintenance", "fetch", make_list![0, 1].into(), Ok(vec![records_record.clone()].into()))),
                Box::new(ExpectCall("shv/site1/.app", "date", Ok(shvproto::DateTime::now().add_hours(-1).into()))),
                Box::new(ExpectRecordsDb {
                    site: "site1",
                    record_name: "maintenance",
                    expected: vec![records_record.clone()],
                }),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncSite: records fetch from sub HP reads its time drift",
            steps: &[
                Box::new(UseRecordsSite { site_path: "subhp1/site1", sub_hp: "subhp1" }),
                Box::new(SyncCommand::SyncSite("subhp1/site1".to_string())),
                Box::new(ExpectCall("shv/subhp1/.history/site1/.records/maintenance", "span", Ok(make_list![0, 1, 1, RpcValue::null()].into()))),
                Box::new(ExpectCallParam("shv/subhp1/.history/site1/.records/maintenance", "fetch", make_list![0, 1].into(), Ok(vec![records_record.clone()].into()))),
                Box::new(ExpectCall("shv/subhp1/.history/site1", "timeDrift", Ok(make_map!("dt" => 1_700_000_000_000_i64, "offset" => 3_600_000_i64).into()))),
                Box::new(ExpectRecordsDb {
                    site: "subhp1/site1",
                    record_name: "maintenance",
                    expected: vec![records_record.clone()],
                }),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncSite: records fetch from sub HP falls back to device date when no time drift",
            steps: &[
                Box::new(UseRecordsSite { site_path: "subhp1/site1", sub_hp: "subhp1" }),
                Box::new(SyncCommand::SyncSite("subhp1/site1".to_string())),
                Box::new(ExpectCall("shv/subhp1/.history/site1/.records/maintenance", "span", Ok(make_list![0, 1, 1, RpcValue::null()].into()))),
                Box::new(ExpectCallParam("shv/subhp1/.history/site1/.records/maintenance", "fetch", make_list![0, 1].into(), Ok(vec![records_record.clone()].into()))),
                Box::new(ExpectCall("shv/subhp1/.history/site1", "timeDrift", Ok(RpcValue::null()))),
                Box::new(ExpectCall("shv/subhp1/site1/.app", "date", Ok(shvproto::DateTime::now().add_hours(-1).into()))),
                Box::new(ExpectRecordsDb {
                    site: "subhp1/site1",
                    record_name: "maintenance",
                    expected: vec![records_record.clone()],
                }),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncSite: Remote - has files, local - empty",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15-557.log2", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: chunk download",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes()[..100].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 100, "size" => (DUMMY_LOGFILE.len().cast_signed()) - 100).into(), Ok(DUMMY_LOGFILE.as_bytes()[100..].into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15-557.log2", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: File API detection error",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Err(RpcError::new(shvrpc::rpcmessage::RpcErrorCode::MethodCallTimeout, "Simulated test timeout")))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncAll: File without chronological order",
            steps: &[
                Box::new(SyncCommand::SyncAll),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-08T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                        make_list!["2022-07-07T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-08T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15-557.log2", DUMMY_LOGFILE), ("site1/2022-07-08T18-06-15-557.log2", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: File without chronological order",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-08T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                        make_list!["2022-07-07T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-08T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15-557.log2", DUMMY_LOGFILE), ("site1/2022-07-08T18-06-15-557.log2", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Remote has one empty file and one non-empty file",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list![ "2022-07-05T18-06-15-557.log2", "f", 0 ],
                        make_list![ "2022-07-07T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()]
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-05T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-05T18-06-15-557.log2", ""), ("site1/2022-07-07T18-06-15-557.log2", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Don't download files older than we already have",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15-000.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
            ],
            starting_files: vec![
                ("site1/2022-07-07T18-06-15-557.log2", DUMMY_LOGFILE),
                ("site1/2022-07-07T18-06-15-558.log2", DUMMY_LOGFILE),
            ],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15-557.log2", DUMMY_LOGFILE), ("site1/2022-07-07T18-06-15-558.log2", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Files with same size remote/local size aren't synced",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15-000.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
            ],
            starting_files: vec![
                ("site1/2022-07-07T18-06-15-000.log2", DUMMY_LOGFILE),
            ],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15-000.log2", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Remote sends more data",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15-557.log2", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(very_large_log_file.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncSite: chunk size",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15-557.log2", "f", very_large_log_file.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 0, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[..1_000_000].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 1_000_000, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[1_000_000..2_000_000].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 2_000_000, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[2_000_000..3_000_000].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15-557.log2", "read", make_map!("offset" => 3_000_000, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[3_000_000..4_000_000].into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15-557.log2", very_large_log_file.as_str())],
        },
    ];

    for test_case in test_cases {
        run_test(
            test_case.name,
            test_case.steps,
            test_case.starting_files,
            test_case.expected_file_paths,
            |ccs, _ces, cer, _sync_cmd_rx, state| {
                let (dedup_sender, receiver) = dedup_channel::<SyncCommand>();
                let (finished_tx, sync_finished) = oneshot::channel();
                let task_state = SyncTaskTestState {
                    dedup_sender,
                    sync_finished,
                    state: state.clone(),
                };
                let sync_task = tokio::spawn(async move {
                    sync_task(ccs, cer, state, receiver).await;
                    finished_tx.send(()).expect("Sync completion receiver should remain open");
                });
                (sync_task, task_state)
            },
            |state| {
                state.dedup_sender.close_channel();
            },
            &[]
        ).await?;
    }

    Ok(())
}

#[tokio::test]
async fn sync_task_test_log3() -> std::result::Result<(), PrettyJoinError> {
    init_logger();

    // The content is not important for a sync test
    static DUMMY_LOGFILE: &str = "entry1\nentry2\nentry3";

    let very_large_log_file = "entrydata\n".to_string().repeat(400_000);
    let test_cases = [
        TestCase {
            name: "SyncSite: Remote and local - empty",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(Vec::<RpcValue>::new().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncSite: Remote - has files, local - empty",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15.log3", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: chunk download",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes()[..10].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 10, "size" => (DUMMY_LOGFILE.len().cast_signed()) - 10).into(), Ok(DUMMY_LOGFILE.as_bytes()[10..].into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15.log3", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: File API detection error",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Err(RpcError::new(shvrpc::rpcmessage::RpcErrorCode::MethodCallTimeout, "Simulated test timeout")))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncAll: File without chronological order",
            steps: &[
                Box::new(SyncCommand::SyncAll),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-08T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-08T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15.log3", DUMMY_LOGFILE), ("site1/2022-07-08T18-06-15.log3", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: File without chronological order",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-08T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-08T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15.log3", DUMMY_LOGFILE), ("site1/2022-07-08T18-06-15.log3", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Remote has one empty file and one non-empty file",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list![ "2022-07-05T18-06-15.log3", "f", 0 ],
                        make_list![ "2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()]
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-05T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(DUMMY_LOGFILE.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-05T18-06-15.log3", ""), ("site1/2022-07-07T18-06-15.log3", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Don't download files older than we already have",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
            ],
            starting_files: vec![
                ("site1/2022-07-07T18-06-16.log3", DUMMY_LOGFILE), // Adjusted to be "newer" than the 15:00 remote file
                ("site1/2022-07-07T18-06-17.log3", DUMMY_LOGFILE),
            ],
            expected_file_paths: vec![("site1/2022-07-07T18-06-16.log3", DUMMY_LOGFILE), ("site1/2022-07-07T18-06-17.log3", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Files with same size remote/local size aren't synced",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
            ],
            starting_files: vec![
                ("site1/2022-07-07T18-06-15.log3", DUMMY_LOGFILE),
            ],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15.log3", DUMMY_LOGFILE)],
        },
        TestCase {
            name: "SyncSite: Remote sends more data",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15.log3", "f", DUMMY_LOGFILE.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => DUMMY_LOGFILE.len().cast_signed()).into(), Ok(very_large_log_file.as_bytes().into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![],
        },
        TestCase {
            name: "SyncSite: chunk size",
            steps: &[
                Box::new(SyncCommand::SyncSite("site1".to_string())),
                Box::new(ExpectCall("shv/site1/.app/shvjournal", "lsfiles", Ok(make_list![
                        make_list!["2022-07-07T18-06-15.log3", "f", very_large_log_file.len().cast_signed()],
                ].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "dir", "sha1".into(), Ok(true.into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 0, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[..1_000_000].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 1_000_000, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[1_000_000..2_000_000].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 2_000_000, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[2_000_000..3_000_000].into()))),
                Box::new(ExpectCallParam("shv/site1/.app/shvjournal/2022-07-07T18-06-15.log3", "read", make_map!("offset" => 3_000_000, "size" => 1_000_000).into(), Ok(very_large_log_file.as_bytes()[3_000_000..4_000_000].into()))),
            ],
            starting_files: vec![],
            expected_file_paths: vec![("site1/2022-07-07T18-06-15.log3", very_large_log_file.as_str())],
        },
    ];

    for test_case in test_cases {
        run_test(
            test_case.name,
            test_case.steps,
            test_case.starting_files,
            test_case.expected_file_paths,
            |ccs, _ces, cer, _sync_cmd_rx, state| {
                let (dedup_sender, receiver) = dedup_channel::<SyncCommand>();
                let (finished_tx, sync_finished) = oneshot::channel();
                let task_state = SyncTaskTestState {
                    dedup_sender,
                    sync_finished,
                    state: state.clone(),
                };
                let sync_task = tokio::spawn(async move {
                    sync_task(ccs, cer, state, receiver).await;
                    finished_tx.send(()).expect("Sync completion receiver should remain open");
                });
                (sync_task, task_state)
            },
            |state| {
                state.dedup_sender.close_channel();
            },
            &[]
        ).await?;
    }

    Ok(())
}
