//! `LlamaSwitch` against a fake `systemctl` script and a fake llama-server
//! on loopback. Nothing here touches a real unit.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use vault_doorbell::{
    parse_allowlist, read_selected, render_model_env, LlamaSwitch, QuietHours, RunError,
};

struct Rig {
    _tmp: tempfile::TempDir,
    state: PathBuf,
    env: PathBuf,
    switch: LlamaSwitch,
}

fn write_script(path: &Path, state: &Path) {
    let s = state.display();
    let text = format!(
        "#!/bin/sh\n[ \"$1\" = __probe ] && exit 0\necho \"$2 $3\" >> {s}/log\ncase \"$2\" in\n  stop) [ -f {s}/stuck ] || rm -f {s}/running ;;\n  start) [ -f {s}/nostart ] && exit 1; touch {s}/running ;;\n  is-active) [ -f {s}/running ] || exit 3 ;;\nesac\nexit 0\n"
    );
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    // `exec` fails with ETXTBSY ("text file busy") while any process still has
    // the file open for writing. Tests run in parallel threads, and a child
    // another test forks between our `write` and `close` inherits our write
    // descriptor until it execs. Run the script once (a no-op probe that logs
    // nothing) and retry until it starts, so no test runs into that window.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match std::process::Command::new(path).arg("__probe").status() {
            Ok(status) => {
                assert!(status.success());
                break;
            }
            Err(e) if e.raw_os_error() == Some(libc::ETXTBSY) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the fake systemctl stayed busy"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("cannot run the fake systemctl: {e}"),
        }
    }
}

/// Answers like llama-server, driven by the env file and the `running`
/// marker the fake systemctl keeps.
async fn fake_llama(state: PathBuf, env: PathBuf) -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let state = state.clone();
            let env = env.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("/").to_string();
                let running = state.join("running").exists();
                let sel = read_selected(&env);
                let model = sel.path.clone().unwrap_or_default();
                let ctx: u64 = std::fs::read_to_string(&env)
                    .ok()
                    .and_then(|t| {
                        t.lines()
                            .find_map(|l| l.strip_prefix("LLAMA_CTX=").map(str::to_string))
                    })
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                let (code, body) = if !running {
                    (503, "{}".to_string())
                } else {
                    match path.as_str() {
                        "/health" if model.contains("broken") => {
                            (503, r#"{"error":"loading"}"#.to_string())
                        }
                        "/health" => (200, r#"{"status":"ok"}"#.to_string()),
                        "/props" => (
                            200,
                            serde_json::json!({
                                "default_generation_settings": {"n_ctx": ctx},
                                "model_path": model,
                            })
                            .to_string(),
                        ),
                        "/v1/models" if model.contains("twin") => {
                            (200, r#"{"data":[{"id":"a"},{"id":"b"}]}"#.to_string())
                        }
                        "/v1/models" => (200, r#"{"data":[{"id":"a"}]}"#.to_string()),
                        _ => (404, "{}".to_string()),
                    }
                };
                let reply = format!(
                    "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(reply.as_bytes()).await;
            });
        }
    });
    port
}

async fn rig(minute: u16) -> Rig {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let models = tmp.path().join("models");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::create_dir_all(&models).unwrap();
    for name in ["qwen.gguf", "gemma.gguf", "broken.gguf", "twin.gguf"] {
        std::fs::write(models.join(name), b"gguf").unwrap();
    }
    let m = models.display();
    let toml = format!(
        "[[model]]\nid = \"qwen\"\nlabel = \"Qwen3.5-9B Q5_K_M\"\npath = \"{m}/qwen.gguf\"\nctx = 16384\n\
         [[model]]\nid = \"gemma\"\nlabel = \"Gemma 4 12B-it\"\npath = \"{m}/gemma.gguf\"\nctx = 8192\nargs = [\"--flash-attn\", \"on\"]\n\
         [[model]]\nid = \"broken\"\npath = \"{m}/broken.gguf\"\nctx = 4096\n\
         [[model]]\nid = \"twin\"\npath = \"{m}/twin.gguf\"\nctx = 4096\n\
         [[model]]\nid = \"gone\"\npath = \"{m}/gone.gguf\"\nctx = 4096\n"
    );
    let allowlist_path = tmp.path().join("models.toml");
    std::fs::write(&allowlist_path, &toml).unwrap();
    let list = parse_allowlist(&toml, tmp.path()).unwrap();
    let env = tmp.path().join("cfg/model.env");
    std::fs::create_dir_all(env.parent().unwrap()).unwrap();
    std::fs::write(&env, render_model_env(&list[0], None)).unwrap();
    std::fs::write(state.join("running"), b"").unwrap();
    let script = tmp.path().join("systemctl");
    write_script(&script, &state);
    let port = fake_llama(state.clone(), env.clone()).await;
    let switch = LlamaSwitch {
        device_id: "towerx".into(),
        allowlist_path,
        home: tmp.path().to_path_buf(),
        model_env: env.clone(),
        unit: "llama-server.service".into(),
        systemctl: script.display().to_string(),
        llama_url: format!("http://127.0.0.1:{port}"),
        health_timeout: Duration::from_millis(800),
        poll: Duration::from_millis(50),
        max_models: 1,
        trusted_senders: vec!["koder".into()],
        quiet_hours: Some(QuietHours::parse("23:00-07:00").unwrap()),
        clock: Arc::new(move || Some(minute)),
        default_bin: tmp.path().join("llama-server"),
    };
    Rig {
        _tmp: tmp,
        state,
        env,
        switch,
    }
}

fn log(rig: &Rig) -> Vec<String> {
    std::fs::read_to_string(rig.state.join("log"))
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

const AFTERNOON: u16 = 14 * 60;

#[tokio::test]
async fn switch_stops_writes_starts_and_reports_old_and_new() {
    let rig = rig(AFTERNOON).await;
    let text = rig
        .switch
        .run("switch gemma", Some(true), "koder")
        .await
        .unwrap();
    assert_eq!(read_selected(&rig.env).id.as_deref(), Some("gemma"));
    let env = std::fs::read_to_string(&rig.env).unwrap();
    assert!(env.contains("LLAMA_CTX=8192"));
    assert!(env.contains("LLAMA_EXTRA_ARGS=\"--flash-attn on\""));
    // One model at a time: stopped and confirmed inactive before start.
    assert_eq!(
        log(&rig),
        vec![
            "stop llama-server.service",
            "is-active llama-server.service",
            "start llama-server.service"
        ]
    );
    assert!(text.contains("| Result | switched |"));
    assert!(text.contains("`qwen` (Qwen3.5-9B Q5_K_M)"));
    assert!(text.contains("`gemma` (Gemma 4 12B-it)"));
    assert!(text.contains("| nCtx | 8192 |"));
    assert!(text.contains("\"ok\":true"));
    assert!(text.contains("\"old\":\"qwen\""));
    assert!(text.contains("\"healthMs\":"));
    assert!(!text.contains("null"));
}

#[tokio::test]
async fn switch_to_the_same_model_restarts_it() {
    let rig = rig(AFTERNOON).await;
    let text = rig
        .switch
        .run(r#"{"op":"switch","model":"qwen"}"#, Some(true), "koder")
        .await
        .unwrap();
    assert!(text.contains("\"old\":\"qwen\",") || text.contains("\"old\":\"qwen\""));
    assert!(text.contains("\"new\":\"qwen\""));
    assert_eq!(log(&rig).len(), 3);
}

#[tokio::test]
async fn health_timeout_rolls_back_to_the_previous_model() {
    let rig = rig(AFTERNOON).await;
    let before = std::fs::read(&rig.env).unwrap();
    let err = rig
        .switch
        .run("switch broken", Some(true), "koder")
        .await
        .unwrap_err();
    let RunError::Partial { reason, text } = err else {
        panic!("expected a partial error, got {err:?}");
    };
    assert_eq!(reason, "model switch failed; rolled back");
    assert_eq!(std::fs::read(&rig.env).unwrap(), before);
    assert!(text.contains("llama-server was not healthy in time"));
    assert!(text.contains("| Rollback to | `qwen` |"));
    assert!(text.contains("| Health after rollback | 200 |"));
    assert!(text.contains("\"rolledBack\":true"));
    assert_eq!(
        log(&rig),
        vec![
            "stop llama-server.service",
            "is-active llama-server.service",
            "start llama-server.service",
            "stop llama-server.service",
            "start llama-server.service"
        ]
    );
}

#[tokio::test]
async fn more_loaded_models_than_max_models_rolls_back() {
    let rig = rig(AFTERNOON).await;
    let err = rig
        .switch
        .run("switch twin", Some(true), "koder")
        .await
        .unwrap_err();
    let RunError::Partial { reason, text } = err else {
        panic!("expected a partial error, got {err:?}");
    };
    assert_eq!(reason, "model switch failed; rolled back");
    assert!(text.contains("more models are loaded than max_models allows"));
    assert_eq!(read_selected(&rig.env).id.as_deref(), Some("qwen"));
}

#[tokio::test]
async fn a_unit_that_will_not_stop_is_never_started_with_a_second_model() {
    let rig = rig(AFTERNOON).await;
    std::fs::write(rig.state.join("stuck"), b"").unwrap();
    let before = std::fs::read(&rig.env).unwrap();
    let err = rig
        .switch
        .run("switch gemma", Some(true), "koder")
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            RunError::Partial {
                reason: "llama-server is still active after stop",
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(std::fs::read(&rig.env).unwrap(), before);
    assert!(!log(&rig).iter().any(|l| l.starts_with("start")));
}

#[tokio::test]
async fn refusals_change_nothing() {
    let rig = rig(AFTERNOON).await;
    let before = std::fs::read(&rig.env).unwrap();
    let cases: &[(&str, Option<bool>, &str, &str)] = &[
        (
            "switch gemma",
            Some(true),
            "grok-bot",
            "sender may not switch models",
        ),
        (
            "switch gemma",
            None,
            "koder",
            "model switch is not approved",
        ),
        (
            "switch gemma",
            Some(false),
            "koder",
            "model switch is not approved",
        ),
        (
            "switch nope",
            Some(true),
            "koder",
            "model is not in the allowlist",
        ),
        (
            "switch /tmp/models/gemma.gguf",
            Some(true),
            "koder",
            "model is not in the allowlist",
        ),
        (
            r#"{"op":"switch","model":"gemma","args":["--port","1"]}"#,
            Some(true),
            "koder",
            "body has fields other than op and model",
        ),
        (
            "switch gemma --port 1",
            Some(true),
            "koder",
            "body is not a llama command",
        ),
    ];
    for (body, approved, from, want) in cases {
        let err = rig.switch.run(body, *approved, from).await.unwrap_err();
        assert_eq!(err, RunError::Rejected(want), "{body} from {from}");
    }
    let missing = rig.switch.run("switch gone", Some(true), "koder").await;
    assert_eq!(missing, Err(RunError::Failed("the model file is missing")));
    assert!(log(&rig).is_empty());
    assert_eq!(std::fs::read(&rig.env).unwrap(), before);
}

#[tokio::test]
async fn quiet_hours_refuse_a_switch_but_not_a_list() {
    let rig = rig(23 * 60 + 30).await;
    let err = rig
        .switch
        .run("switch gemma", Some(true), "koder")
        .await
        .unwrap_err();
    assert_eq!(err, RunError::Rejected("quiet hours"));
    let text = rig.switch.run("list", None, "grok-bot").await.unwrap();
    assert!(text.contains("now inside"));
    assert!(log(&rig).is_empty());

    let mut unknown = rig.switch.clone();
    unknown.clock = Arc::new(|| None);
    let err = unknown
        .run("switch gemma", Some(true), "koder")
        .await
        .unwrap_err();
    assert_eq!(err, RunError::Rejected("local time is unknown"));
}

#[tokio::test]
async fn list_shows_the_allowlist_and_the_live_model() {
    let rig = rig(AFTERNOON).await;
    let text = rig.switch.run("list", None, "anyone").await.unwrap();
    assert!(text.contains("| `qwen` | Qwen3.5-9B Q5_K_M | 16384 | `qwen.gguf` | yes | yes |"));
    assert!(text.contains("| `gone` | gone | 4096 | `gone.gguf` | no |  |"));
    assert!(text.contains("\"selected\":\"qwen\""));
    assert!(text.contains("\"nCtx\":16384"));
    assert!(text.contains("\"loadedModels\":1"));
    assert!(text.contains("\"maxModels\":1"));
    assert!(text.contains("now outside"));
    assert!(log(&rig).is_empty());
}

struct NoteDir(PathBuf);

impl vault_doorbell::NoteWriter for NoteDir {
    fn write_new(&self, rel: &str, bytes: &[u8], writer: &str) -> Result<(), String> {
        assert_eq!(writer, "towerx-llama");
        let path = self.0.join(rel);
        if path.exists() {
            return Err("result note already exists".into());
        }
        std::fs::create_dir_all(path.parent().unwrap()).map_err(|e| e.to_string())?;
        std::fs::write(&path, bytes).map_err(|e| e.to_string())
    }
}

fn llama_request(id: &str, from: &str, body: &str, approved: Option<bool>) -> serde_json::Value {
    let mut doc = serde_json::json!({
        "@context": vault_doorbell::CONTEXT_URL,
        "schemaVersion": 1,
        "@id": format!("https://pawelkat.github.io/vault-ontology/id/request-{id}"),
        "@type": "DoorbellRequest",
        "id": id,
        "from": from,
        "to": "towerx-llama",
        "mode": "Now",
        "callback": "koder",
        "body": body
    });
    if let Some(approved) = approved {
        doc["approved"] = serde_json::json!(approved);
    }
    doc
}

/// Over Zenoh: the worker advertises `LlamaSwitch`, a switch writes a
/// result note with Done, and an untrusted switch is Rejected with no note.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn doorbell_worker_runs_the_switch_and_rejects_untrusted() {
    use vault_common::session::{client_config, router_config};
    use vault_doorbell::{put_request, spawn, validate_callback, wait_callback, Runner, Settings};

    let rig = rig(AFTERNOON).await;
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let ep = format!("tcp/127.0.0.1:{port}");
    let _router = zenoh::open(router_config(std::slice::from_ref(&ep), &[]).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let worker_session = zenoh::open(client_config(std::slice::from_ref(&ep)).unwrap())
        .await
        .unwrap();
    let vault = rig.state.join("vault");
    let settings = Settings {
        worker_id: "towerx-llama".into(),
        device_id: "towerx".into(),
        runner_kind: "LlamaSwitch".into(),
        proxy_url: String::new(),
        state_dir: rig.state.join("doorbell"),
        default_timeout: Duration::from_secs(60),
        note_scan: None,
    };
    let _worker = spawn(
        worker_session,
        settings,
        Runner::LlamaSwitch(Arc::new(rig.switch.clone())),
        Arc::new(NoteDir(vault.clone())),
    )
    .await
    .unwrap();
    let client = zenoh::open(client_config(std::slice::from_ref(&ep)).unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let send = |id: &'static str, from: &'static str, body: &'static str, approved| {
        let client = client.clone();
        async move {
            let waiter = {
                let client = client.clone();
                tokio::spawn(async move {
                    wait_callback(&client, "koder", id, Duration::from_secs(10)).await
                })
            };
            tokio::time::sleep(Duration::from_millis(200)).await;
            put_request(&client, &llama_request(id, from, body, approved))
                .await
                .unwrap();
            let cb = waiter.await.unwrap().unwrap();
            validate_callback(&cb).unwrap();
            cb
        }
    };

    let cb = send(
        "llama-untrusted-20261130-1500",
        "grok-bot",
        "switch gemma",
        Some(true),
    )
    .await;
    assert_eq!(cb["status"], "Rejected");
    assert_eq!(cb["reason"], "sender may not switch models");
    assert!(cb.get("resultRef").is_none());

    let cb = send(
        "llama-switch-20261130-1501",
        "koder",
        "switch gemma",
        Some(true),
    )
    .await;
    assert_eq!(cb["status"], "Done", "{cb}");
    let note = std::fs::read_to_string(vault.join(cb["resultRef"].as_str().unwrap())).unwrap();
    assert!(note.contains("worker: towerx-llama\n"));
    assert!(note.contains("| Result | switched |"));
    assert_eq!(read_selected(&rig.env).id.as_deref(), Some("gemma"));
}

#[tokio::test]
async fn host_run_skips_the_sender_check_but_not_quiet_hours_or_the_allowlist() {
    let rig = rig(AFTERNOON).await;
    rig.switch.run_on_host("switch gemma").await.unwrap();
    assert_eq!(read_selected(&rig.env).id.as_deref(), Some("gemma"));
    assert_eq!(
        rig.switch.run_on_host("switch /tmp/x.gguf").await,
        Err(RunError::Rejected("model is not in the allowlist"))
    );
    let night = rig_switch_at(&rig, 2 * 60);
    assert_eq!(
        night.run_on_host("switch qwen").await,
        Err(RunError::Rejected("quiet hours"))
    );
}

#[tokio::test]
async fn a_held_lock_refuses_a_second_switch() {
    use std::os::fd::AsRawFd;
    let rig = rig(AFTERNOON).await;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(rig.env.parent().unwrap().join(".model-switch.lock"))
        .unwrap();
    // SAFETY: test-owned descriptor.
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);
    assert_eq!(
        rig.switch.run("switch gemma", Some(true), "koder").await,
        Err(RunError::Rejected("another model switch is running"))
    );
    assert!(log(&rig).is_empty());
    // Unlock explicitly. Closing the descriptor is not enough here: the test
    // binary runs other tests that spawn the fake `systemctl`, and a child
    // forked while this descriptor was open holds a duplicate of the open
    // file description (so of the lock) until it execs. `LOCK_UN` releases
    // the lock for every duplicate at once.
    // SAFETY: test-owned descriptor.
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
    drop(lock);
    rig.switch
        .run("switch gemma", Some(true), "koder")
        .await
        .unwrap();
}

fn rig_switch_at(rig: &Rig, minute: u16) -> LlamaSwitch {
    let mut sw = rig.switch.clone();
    sw.clock = Arc::new(move || Some(minute));
    sw
}
