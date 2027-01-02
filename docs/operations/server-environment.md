# ElasticKV サーバーの環境変数

サーバーのソースが参照する環境変数と、本番 StatefulSet がコンテナの起動時に渡す環境変数を示す。「未指定」は 2027 年 1 月 1 日に確認した StatefulSet のコンテナ定義に値がないことを指す。既定動作は GitHub の `main`（`e42feee9e`）を基準とし、本番イメージのソースは `700d72c01` だった。[本番 GitOps の StatefulSet](https://github.com/bootjp/k8s-gitops/blob/a731f1227abc16c69ea4119ef78ec4e5d1e48ad4/apps/elastickv/statefulset.yaml)、[リリース記録](https://github.com/bootjp/k8s-gitops/blob/a731f1227abc16c69ea4119ef78ec4e5d1e48ad4/apps/elastickv/release-state.json)

## 本番で明示している設定

| 環境変数 | 本番値 | 用途と未設定時の動作 | 判定 |
| --- | --- | --- | --- |
| `ELASTICKV_MVCC_ASYNC_STORAGE` | `1` | 旧バイナリで、認証済み WAL のリカバリーを構成した非保護グループに非同期ストレージを選ぶ。旧バイナリでの既定は同期。 | 今回廃止。対象グループでは自動選択する。旧バイナリで同じ経路を選ぶときは `1` が必要。 |
| `ELASTICKV_RAFT_DISPATCHER_LANES` | `1` | 旧バイナリで、ピアごとの複製とスナップショット送信を個別のワーカーで処理する。 | 今回廃止。サーバー起動時は常に複数レーンを使う。旧バイナリで同じ構成にするには `1` が必要。 |
| `ELASTICKV_RAFT_PRE_VOTE` | `true` | Raft 選挙前の PreVote。既定で有効。 | 明示値は既定と同じ。手動のクォーラム復旧時に無効化できる。 |
| `ELASTICKV_MVCC_RECOVERY_PROVISION_DIR` | `/var/lib/elastickv-mvcc-recovery` | Raft データ領域と独立した MVCC リカバリー資材の場所。未設定時は外部ディレクトリを指定しない。 | ディレクトリ指定。 |
| `ELASTICKV_LOCK_RESOLVER_ENABLED` | `false` | バックグラウンドのトランザクションロック解決。既定で有効。 | 本番で停止中。 |
| `ELASTICKV_FSM_COMPACTOR_ENABLED` | `true` | FSM の MVCC バージョンを整理するバックグラウンド処理。既定で有効。 | 明示値は既定と同じ。コンパクションを個別に停止できる。 |
| `ELASTICKV_RAFT_SNAPSHOT_COUNT` | `1000000` | FSM スナップショットを作成するまでに進む適用済み Raft エントリ数。既定は `100000`。 | しきい値。 |
| `ELASTICKV_REDIS_DELTA_COMPACTOR_ENABLED` | `false` | Redis の差分整理と旧 TTL メタデータのインライン化などを行うバックグラウンド処理。既定で有効。 | 本番で停止中。 |
| `ELASTICKV_PEBBLE_CACHE_MB` | `32` | プロセスで共有する Pebble ブロックキャッシュを MiB で指定する。既定は実効メモリの 25%。実効メモリを取得できない場合は 256 MiB。 | 容量指定。 |
| `ELASTICKV_RAFT_SEND_STREAM` | `false` | 対応ピアへの通常の Raft メッセージ送信で `SendStream` を使う。既定で有効。`false` は送信を単発 RPC に戻す。 | 本番で単発 RPC を使用。混在バージョンと緊急切り戻しの設定。 |
| `ELASTICKV_FSM_SYNC_MODE` | `nosync` | Raft エントリを FSM に適用するとき、Pebble の書き込みを同期するか選ぶ。既定は `sync`。 | FSM 適用時の永続化設定。 |
| `ELASTICKV_RAFT_MAX_SNAPSHOT_PAYLOAD_BYTES` | `34359738368` | 受信するスナップショット 1 件のスプール容量の上限。既定は 16 GiB。 | 本番は 32 GiB。 |
| `ELASTICKV_REDIS_PER_PEER_CONNECTIONS` | `512` | Redis クライアントの接続元 IP ごとの同時接続数上限。既定は `512`。 | 明示値は既定と同じ。プロキシの接続数に合わせて調整する。 |
| `GOMEMLIMIT` | `1800MiB` | Go ランタイムが GC に使うメモリのソフト上限。 | 容量指定。 |
| `POD_NAME` | Pod 名 | Kubernetes が注入し、Raft ID とノードアドレスの起動引数の展開に使う。 | Pod ごとの値。 |
| `POD_NAMESPACE` | Pod の名前空間 | Kubernetes が注入し、サービス DNS 名を含む起動引数の展開に使う。 | Pod ごとの値。 |
| `ADMIN_FULL_ACCESS_KEYS` | Secret 参照 | Kubernetes が `--adminFullAccessKeys` の値として展開する。 | 認証情報。 |

参照先は [Raft エンジン](../../internal/raftengine/etcd/engine.go)、[Raft ストリーミングの切り戻し手順](../design/2026_04_18_implemented_raft_grpc_streaming_transport.md)、[バックグラウンド処理](../../internal/server/background.go)、[Pebble 設定](../../store/lsm_store.go)、[Redis 接続制限](../../adapter/redis_peer_limiter.go)。

## 本番 StatefulSet で未指定の設定

### Raft、ストレージ、実行資源

| 環境変数 | 用途と未設定時の動作 |
| --- | --- |
| `ELASTICKV_RAFT_MAX_WAL_FILES` | 保持する古い WAL セグメントの削除基準。既定は `5`。 |
| `ELASTICKV_RAFT_MAX_RETAINED_FSM_SNAPSHOT_BYTES` | 保持する FSM スナップショットの合計容量の目安。既定は 16 GiB で、少なくとも最新の 1 件を残す。 |
| `ELASTICKV_RAFT_SNAPSHOT_SPOOL_MIN_FREE_BYTES` | スナップショット受信時にスプール用ファイルシステムに残す空き容量。既定は 1 GiB。 |
| `ELASTICKV_WAL_V2_VERIFY_EVERY_SAVE` | `true` で変換済み WAL v2 の保存ごとに読み戻し検証を行う。既定は毎回の読み戻しを省く。 |
| `ELASTICKV_PEBBLE_CACHE_PERCENT` | 実効メモリに占める共有 Pebble キャッシュの割合。既定は 25%。有効な `ELASTICKV_PEBBLE_CACHE_MB` を優先する。 |
| `ELASTICKV_MEMORY_SHUTDOWN_THRESHOLD_MB` | Go ヒープの使用中領域（`HeapInuse` 相当）が指定したしきい値（MiB）に達すると停止を要求する。RSS やコンテナ全体のメモリ使用量の増加だけでは停止しない。未指定または `0` で監視しない。 |
| `ELASTICKV_MEMORY_SHUTDOWN_POLL_INTERVAL` | メモリ監視の計測間隔。既定は `1s`。 |
| `ELASTICKV_SCAN_PAGE_LIMIT` | RawKV Scan の 1 ページ当たり最大行数。既定は `1024`。 |
| `RAFTADMIN_HEALTH_POLL_INTERVAL_MS` | リーダー向け gRPC health の更新間隔。既定は 250 ms、下限は 10 ms。 |

### MVCC、管理認証、互換性

| 環境変数 | 用途と未設定時の動作 |
| --- | --- |
| `ELASTICKV_MVCC_ACTIVATION_DIR` | MVCC 形式の有効化で使うグループごとの信頼情報と署名済み要求を置くディレクトリ。未設定では構成しない。 |
| `ELASTICKV_MVCC_LEARNER_SIGNING_DIR` | MVCC learner のインストール完了通知やピア認証で使うグループごとの署名鍵を置くディレクトリ。 |
| `ELASTICKV_MVCC_PROTECTED_BASELINE_DIR` | 保護グループの MVCC 起動時に検証する署名済みベースラインを置くディレクトリ。 |
| `ELASTICKV_MVCC_RAFT_PEER_AUTH` | `1` で MVCC Raft ピア認証を構成する。信頼情報とローカル署名鍵が必要。 |
| `ELASTICKV_MVCC_RESEAL_CONFIG` | MVCC の再暗号化で使う許可情報を含む構成ファイル。未指定では再暗号化を構成しない。 |
| `ELASTICKV_ENABLE_MIGRATION_IMPORT_OPCODE` | オンライン分割移行でインポート操作を許可する。既定で無効。 |
| `ELASTICKV_ENABLE_MIGRATION_PROMOTE_OPCODE` | オンライン分割移行で取り込み済みデータの昇格操作を許可する。既定で無効。 |
| `ELASTICKV_ENABLE_MIGRATION_CLEANUP_OPCODE` | オンライン分割移行で旧データ等を整理する操作を許可する。既定で無効。 |
| `ELASTICKV_ADMIN_SESSION_SIGNING_KEY` | 管理 UI のセッション署名・検証に使う現在の鍵。 |
| `ELASTICKV_ADMIN_SESSION_SIGNING_KEY_PREVIOUS` | ローテーション後も発行済みセッションを検証するための旧鍵。 |
| `ELASTICKV_KEK_BASE64` | テスト・CI で使う静的な鍵暗号化鍵（KEK）。ファイルまたは URI 方式と排他的。 |
| `VAULT_TOKEN` | KEK に Vault Transit を選んだときの認証トークン。Vault SDK は `VAULT_ADDR` などの標準設定も読む。 |

### Redis、DynamoDB、SQS、トランザクション

| 環境変数 | 用途と未設定時の動作 |
| --- | --- |
| `ELASTICKV_REDIS_KEY_INDEX` | 単一データグループで Redis キー列挙用の索引を使う。既定で有効。 |
| `ELASTICKV_REDIS_HEAVY_COMMAND_SLOTS` | Redis の重いコマンドの同時実行枠。既定は `2 × GOMAXPROCS`。`0` 以下で枠による制限を外す。 |
| `ELASTICKV_REDIS_ONEPHASE_DEDUP` | Redis の対象トランザクションで再試行を重複排除する。既定で有効。`0` で無効。 |
| `ELASTICKV_DYNAMODB_ONEPHASE_DEDUP` | DynamoDB の対象トランザクションで再試行を重複排除する。既定で有効。`0` で無効。 |
| `ELASTICKV_SQS_ONEPHASE_DEDUP` | SQS の対象トランザクションで再試行を重複排除する。`1` で有効。 |
| `ELASTICKV_DYNAMODB_ITEM_RECEIPTS` | `1` で DynamoDB の項目単位の実行レシートをデータグループの必須機能にする。確定済みの要件は再起動後も有効。 |
| `ELASTICKV_DYNAMODB_ITEM_RECEIPT_GROUPS` | DynamoDB の項目単位レシートを新たに必須化するグループ ID のカンマ区切りリスト。機能を有効にしてリストを省略すると全データグループが対象。 |
| `ELASTICKV_2PC_OWNERS` | `1` で 2 フェーズコミットの採用済み試行を記録する機能をデータグループの必須機能にする。確定済みの要件は再起動後も有効。 |
| `ELASTICKV_SINGLE_GROUP_REDIS_FENCE_GC` | 非保護の単一データグループで Redis の再試行フェンスを自動整理する。対象グループでは既定で有効。 |
| `ELASTICKV_MULTI_GROUP_REDIS_FENCE_GC` | `true` で、確立済みカタログのある非保護の複数データグループで Redis の再試行フェンスを自動整理する。 |
| `ELASTICKV_LEGACY_REDIS_FENCE_GC` | `true` で、管理認証付きの単一非保護グループに旧 Redis フェンスの手動整理 RPC を登録する。 |
| `ELASTICKV_REDIS_TXN_CLEANUP` | `true` で、管理認証付きの単一非保護グループに Redis トランザクション記録の手動整理 RPC を登録する。 |
| `ELASTICKV_TXN_DECISION_GC` | 対象となる非保護グループでトランザクション決定記録を自動整理する。`false` で停止。 |
| `ELASTICKV_TXN_DECISION_GC_THROUGH` | トランザクション決定記録の自動整理に HLC の上限を設ける。未指定では運用上限を追加しない。 |

### S3

| 環境変数 | 用途と未設定時の動作 |
| --- | --- |
| `ELASTICKV_S3_BLOB_OFFLOAD` | Raft エントリ外に S3 オブジェクトのチャンクを保存する方式への移行を許可する。既定で無効。各ピアの対応確認も必要。 |
| `ELASTICKV_S3_CHUNKBLOB_MIN_REPLICAS` | オフロードしたチャンクに必要な耐久コピー数。既定は Raft のクォーラムに基づく。明示値は 2 以上。 |
| `ELASTICKV_S3_CHUNKBLOB_FETCH_WORKERS` | フォロワーが欠落チャンクを補うワーカー数。既定は `4`。 |
| `ELASTICKV_S3_CHUNKBLOB_FETCH_QUEUE_SIZE` | フォロワーのチャンク取得キューの件数。既定は `4096`。 |
| `ELASTICKV_S3_CHUNKBLOB_FETCH_RATE_PER_PEER` | ピアごとのチャンク取得レート。既定は毎秒 `32` 件。 |
| `ELASTICKV_S3_CHUNKBLOB_FETCH_BURST_PER_PEER` | ピアごとのチャンク取得のバースト枠。既定は `8` 件。 |
| `ELASTICKV_S3_CHUNKBLOB_BACKFILL_SCAN_INTERVAL` | 欠落チャンクを探索する間隔。既定は `1m`。 |
| `ELASTICKV_S3_LEGACY_MIGRATION_ENABLED` | 旧形式の S3 オブジェクトをチャンク方式に移行するワーカーを起動する。既定で無効。移行を有効にする場合は `ELASTICKV_S3_BLOB_OFFLOAD=true` が必要。オフロードが無効だと S3 の起動処理はエラーになる。 |
| `ELASTICKV_S3_LEGACY_MIGRATION_BURN_IN_START` | 移行前の 30 日間の稼働確認を数える開始日時。移行を有効にするときは RFC 3339 形式で指定する。 |
| `ELASTICKV_S3_LEGACY_MIGRATION_SCAN_INTERVAL` | 旧オブジェクトを探索する間隔。既定は `5m`。 |
| `ELASTICKV_S3_LEGACY_MIGRATION_PAGE_SIZE` | 旧オブジェクトの探索 1 ページ当たりの件数。既定は `64`。 |
| `ELASTICKV_S3_LEGACY_MIGRATION_MAX_CANDIDATES_PER_PASS` | 移行ワーカーが 1 回の走査で扱う最大候補数。既定は `64`。 |
| `ELASTICKV_S3_LEGACY_MIGRATION_OBJECT_TIMEOUT` | 旧オブジェクト 1 件の移行タイムアウト。既定は `2m`。 |
| `ELASTICKV_S3_PUT_ADMISSION_MAX_INFLIGHT_BYTES` | 同時進行する S3 PUT の予約済みバイト数上限。既定は 256 MiB。 |
| `ELASTICKV_S3_DISPATCH_ADMISSION_TIMEOUT` | S3 PUT が予約枠を待つ上限。既定は `30s`。 |
| `ELASTICKV_S3_PUT_ADMISSION_CHUNKED_INCREMENTAL` | チャンク転送の S3 PUT で受付枠を段階的に予約する。既定で有効。 |

### 診断

| 環境変数 | 用途と未設定時の動作 |
| --- | --- |
| `ELASTICKV_REDIS_TRACE` | `1` で Redis コマンドなどの処理トレースを記録する。 |
| `ELASTICKV_RAW_TRACE` | `1` で RawKV の処理トレースを記録する。 |
| `ELASTICKV_LIST_TRACE` | `1` で Redis リスト関連の FSM 適用トレースを記録する。 |
| `ELASTICKV_JEPSEN_LIST_FINGERPRINTS` | `1` でリスト適用トレースに Jepsen 検証用のフィンガープリントを加える。 |
| `ELASTICKV_FS_ACCOUNTING_TRACE` | `1` でファイルシステムの操作ジャーナルのコミット情報を記録する。 |

`ELASTICKV_PEBBLE_SST_INGEST_SNAPSHOT` は MVCC v2 専用化の時点で読み取りを廃止した。現行の Pebble スナップショットは v2 形式で書き出す。[MVCC v2 の運用手順](../mvcc-v2-only.md)
