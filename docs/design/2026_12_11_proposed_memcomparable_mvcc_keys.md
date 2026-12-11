# Pebble の MVCC キーを MemComparable 形式に移行する設計

Status: Proposed
Author: bootjp
Date: 2026-12-11

## 対象

Pebble に記録する MVCC キーの論理キー部分を、バイト順を保存する自己終端形式にする。同じ論理キーの全バージョンが物理順序上で連続するため、範囲走査は可視版を確定した時点で次の論理キーへ直接 seek できる。RawKV と各アダプターが利用する共通ストアを対象とする。論理キーの名前、クライアントのトランザクション要求、HLC、TTL 判定時点は維持する。Raft 内部では、物理形式に依存していた適用規則と履歴処理コマンドを世代管理する。Redis の論理キー索引は引き続き利用する。

現形式の `K || BE64(^ts)` は末尾からキーと時刻を分解できる。Pebble のバイト順比較では、その分解位置を使わない。例えば次の三つは表示順に並ぶ。

```text
論理キー a       ts = 2^56       61 fe ff ff ff ff ff ff ff
論理キー a\xff   ts = 3 × 2^62   61 ff 3f ff ff ff ff ff ff ff
論理キー a       ts = 1          61 ff ff ff ff ff ff ff fe
```

したがって v1 の汎用範囲走査では、`a` の残りの版をひとまとめに飛ばすと `a\xff` も飛ばす。現行実装は SST ブロック内の物理キー長を使い、同じキーの版だけと確認できた範囲を飛ばす。v2 はこの条件をキー形式そのもので満たす。 [現行の MVCC 版スキップ設計](2026_12_07_proposed_pebble_mvcc_version_skips.md)

## キー形式

```text
v1 MVCC          K || BE64(^ts)
v2 MVCC          01 || E(K) || BE64(^ts)
v2 メタデータ   00 || v1 の物理メタデータキー
```

`E` は任意のバイト列を受け取り、バイト比較順を保存し、ある完全な符号列が別の完全な符号列の接頭辞になることを防ぐ。先頭の名前空間バイトで、MVCC データと Pebble 上の非 MVCC メタデータを分ける。リクエストが利用できる論理キーの予約範囲は、従来どおり別途検証する。v2 専用の Pebble comparer 名を永続化し、比較そのものにはバイト順を使う。

| 候補 | `E(K)` | 物理キーの長さ |
|---|---|---:|
| TiKV 型 | 8 バイトごとに、ゼロで埋めた個数を `p` として `ff-p` を付ける。8 バイトの倍数では終端用に全ゼロのグループを追加 | `9 + 9 × (⌊n/8⌋ + 1)` |
| ElasticKV の既存エスケープ型 | データ中の `00` を `00 ff` に置換し、最後に `00 01` を付ける | `11 + n + z` |
| 現形式 | 生のキーをそのまま使用 | `8 + n` |

`n` は論理キー長、`z` はその中のゼロの個数。例えばエスケープ型では、`a` は `61 00 01`、`a\x00` は `61 00 ff 00 01`、`a\xff` は `61 ff 00 01` になる。`00 01 < 00 ff` なので、ゼロで始まる延長キーも短いキーの全バージョンより後ろに並ぶ。既存エスケープ型を採用する場合は、低レベルのエンコーダーを共有し、DynamoDB とバックアップ CLI の出力はゴールデンテストで固定する。 [TiKV のバイト列コーデック](https://github.com/tikv/tikv/blob/master/components/tikv_util/src/codec/bytes.rs) [TiKV の時刻付加](https://github.com/tikv/tikv/blob/master/components/txn_types/src/types.rs) [ElasticKV の DynamoDB キーエンコード](../../adapter/dynamodb_attrvalue.go)

### 読み書きへの適用

`P(K) = 01 || E(K)` とする。点読みは `SeekGE(P(K) || BE64(^readTS))` の結果から、時刻を除いた部分が `P(K)` と一致する最初の版を取る。可視版の tombstone と TTL は既存の判定に従う。順方向走査でキーを解決した後は `SeekGE(prefixEnd(P(K)))`、逆方向で一つ前の論理キーを探すときは `SeekLT(P(K))` を使う。逆方向で得た候補の可視版は、同じ Pebble スナップショットまたは indexed batch に結び付いた iterator で点読みする。可視版が無い、削除済み、期限切れの各場合も、その論理キーを解決済みとして次へ進める。

論理範囲 `[L, U)` は `[P(L), P(U))` に写す。生の接頭辞 `Q` の走査と、新しい適用規則での接頭辞削除は、論理範囲 `[Q, prefixEnd(Q))` を組み立ててから変換する。空の接頭辞はデータ全体 `[01, 02)`、全バイトが `ff` の接頭辞は `[P(Q), 02)` を使う。完全にエンコードした `P(Q)` を Pebble の接頭辞検索に使うと、延長キーが範囲外になる。

論理キー順のページカーソルは既存の論理境界として継続できる。全版を物理順でたどる `ExportVersions` のカーソルには走査順の世代を持たせる。既存カーソルは v1 世代とし、v2 の iterator での再開を拒否する。例えば上の v1 の例で `a\xff` を送信した直後に v2 へ移ると、未送信の `a@1` がカーソルより前へ移る。外部エクスポートでは、移行前にジョブを完了させるか、コピーとソース削除を止めて、同じ履歴下限・上限からエクスポートをやり直す。再走査時は受信側がジョブのソース系譜と `(論理キー, commit_ts)` で重複を判定し、値や TTL が異なる重複はエラーにする。対象範囲の再照合後にソース削除を再開する。Raft 内部の昇格・削除カーソルは、後述の適用規則で扱う。 [現行のエクスポート再開位置](../../store/lsm_migration.go)

Raft apply の既存バッチで、ユーザーデータ、TTL・論理キー索引・トランザクション等の論理内部キー、適用済み index の物理エンコードをストア形式に合わせる。二重書き込みは不要で、書き込み後の重複版や旧形式の再出現も防げる。store 側に点・範囲・メタデータ・物理行のコーデックを置き、暗号 AAD、スナップショット、OCC、GC も同じ境界を通す。論理キー上限は据え置き、物理キー上限は方式ごとの最悪長に更新する。スナップショット長、compaction チェックポイント、Pebble の制限をそれぞれ検証する。 [Raft FSM apply](../../kv/fsm.go) [Pebble ストア](../../store/lsm_store.go)

## 比較試作

Apple M1 Max、macOS arm64、Go 1.27.4、Pebble v2.1.7。点読みと走査では、合成した 1,024 論理キーに 32 版ずつ事前投入した。SST サイズはそのデータを flush した直後の合計。点読みはバージョン 16 の `SeekGE` と値の取得、走査は 1,024 キーの最新値取得を測り、測定前に同じデータを一巡させた。書き込みは空の DB から開始し、WAL あり・fsync なしで 64 版ずつ連続追記した。各版の値は 48 B、値ヘッダーは 9 B。時間は 5 回の中央値。書き込み中の flush や compaction の影響は分離していない。 [ベンチマークの初期化](../../store/mvcc_memcomparable_prototype_test.go)

| 論理キー | 形式 | 物理キー B/版 | SST B | 点読み µs | 全件走査 ms | 書き込み µs/64 版 |
|---|---|---:|---:|---:|---:|---:|
| ASCII 22 B | v1 | 30 | 497,932 | 6.03 | 1.87 | 81.5 |
| ASCII 22 B | TiKV 型 | 36 | 506,518 | 6.06 | 1.81 | 91.9 |
| ASCII 22 B | エスケープ型 | 33 | 500,511 | 6.16 | 1.82 | 86.0 |
| バイナリ 26 B、ゼロ 3 個 | v1 | 34 | 504,466 | 6.06 | 1.88 | 87.2 |
| バイナリ 26 B、ゼロ 3 個 | TiKV 型 | 45 | 518,603 | 6.02 | 1.79 | 94.8 |
| バイナリ 26 B、ゼロ 3 個 | エスケープ型 | 40 | 512,765 | 6.18 | 1.81 | 90.9 |
| 64 B、ゼロ 56 個 | v1 | 72 | 517,810 | 5.81 | 1.94 | 109.2 |
| 64 B、ゼロ 56 個 | TiKV 型 | 90 | 539,622 | 5.86 | 2.02 | 137.2 |
| 64 B、ゼロ 56 個 | エスケープ型 | 131 | 534,720 | 6.05 | 2.18 | 154.1 |

等長キーの各ケースでは、v1 でも単純な seek でグループを飛ばせる。表は同じ seek 型の読み書きで符号化の差を比べるもので、本番の v1 スキャナー全体や、ゼロから起動する cold read、Raft apply、同期書き込み、Redis の `KEYS` は測定対象外とした。可変長で接頭辞が重なる場合の境界は、別のテストで正逆方向と過去時点の点読みに対して確認した。

既存エスケープ型を暫定候補とする。ASCII とゼロが少ないケースで物理キーが小さく、既存のエンコード規則を共用できる。ゼロが多いケースでは TiKV 型が物理キー長の増加と書き込み時間を抑えた。圧縮された SST のサイズ差は、どのケースでも物理キー長の差より小さい。キー単体でエスケープ型が TiKV 型以下になる条件は `z ≤ 9 × (⌊n/8⌋ + 1) − n − 2`。永続形式の確定前に、実データのキー長とゼロの個数を保持バージョン数で重み付けして集計する。同じ履歴を事前投入した DB での書き込みと、接頭辞が重なる可変長キーでの現行スキャナーとの比較を行い、各試行のばらつきと移行時の容量も記録する。

```bash
go test -tags=mvcc_memcomparable_prototype ./store \
  -run '^TestMemComparablePrototype' -count=1
GOMAXPROCS=2 go test -tags=mvcc_memcomparable_prototype ./store \
  -run '^$' -bench '^BenchmarkMemComparablePrototype$' \
  -benchmem -benchtime=200ms -count=5 -cpu=2
```

## 既存データの起動時移行

移行対象のレプリカは、**v2 のデータ・Raft 構成・HLC などをローカルで復旧し、FSM、Raft の永続状態と交換後の親ディレクトリを同期してからピアのログを受信する。** それまでは当該グループの Raft リスナーを bind せず、ログや snapshot の受信・スプール・応答を開始しない。プロセスが中断された場合も、今回の起動で正規パスの親を同期し、同じ世代を開き直してから公開する。readiness は listen の後、通常の Raft 起動条件を満たした時点で開く。

```text
排他取得 → 中断済み restore の回復 → ローカル復旧計画の確定
  → 候補 FSM の復元・必要な旧 WAL の再生・v2 変換
  → データ・構成・HLC 等をそれぞれ復旧・照合・FSM と Raft 状態の同期
  → 候補の原子的交換 → 親ディレクトリ同期 → 正規の v2 FSM を開いて世代を確認
  → Raft トランスポートを登録して listen → サービス readiness
```

通常データグループの `buildDataGroup` が稼働用 FSM を開く前にローカル復旧を始める。保護付きグループとオフライン復旧にも共通の入口を使う。`BuildRuntimeForGroup` が同期済みの復旧結果を `startRaftServers` に引き渡したグループだけを公開する。この結果には、選択した snapshot、HardState と Raft 構成、FSM と Raft の適用位置、復元済みの HLC 上限・バックアップ pin・read watermark・暗号 cutover 状態、および同期して開き直した FSM の世代を含める。候補で済ませた inline snapshot の復元やデータ変更を正規パスで再実行しない。復旧計画の決定と完了判定はローカルディスク上の情報で行う。 [FSM の起動](../../internal/server/shard_groups.go) [Raft runtime の構築](../../internal/noderuntime/runtime.go) [Raft リスナーの起動](../../internal/server/raft_servers.go)

### 排他・形式判定・復旧計画

互換リリースで、起動・復元・オフライン更新経路に共通のグループディレクトリの排他を導入する。排他を取った後、既存の restore が中断して残したバックアップを現行の規則で回復し、それから正規の `fsm.db` を調べる。マーカーなしで v1 comparer と一致する DB は v1、有効な形式マーカーと対応する comparer が一致する DB は v2 とする。交換後も排他は解放せず、稼働プロセスへ引き継ぐ。ローリング更新時には、この排他に従わない旧イメージの同一 PVC での起動を止める。 [既存の restore 回復](../../store/snapshot_pebble_sst.go) [既存の Raft ディレクトリ所有権](../../internal/raftengine/etcd/namespace_runtime_ownership.go)

WAL に identity を持たない通常グループでは、互換リリースが v1 で稼働している間に系譜を確立する。現在のグループとメンバー構成に束縛した系譜 ID を Raft で確定し、検証済みの v1 snapshot を復旧基点にする。基点のローカル照合記録には、グループ・系譜・レプリカ、snapshot の index・term・構成と本体の digest、対応する FSM の適用位置を含める。identity 付き WAL は現行の identity 検証を続ける。identity のない旧 WAL のヘッダーは維持し、次の内容照合を追加する。[認証済み WAL の起点](#認証済み-wal-の起点)を確定した構成で適用規則を有効化する。 [現行の WAL identity](../../internal/raftengine/etcd/wal_identity.go)

旧 WAL の照合記録は、復旧基点から確定済み位置までのエントリを index 順に結び付ける。SHA-256 の初期値はバージョン付きの用途識別子と基点の照合記録から求める。各エントリでは直前のハッシュと、長さ・型を固定した `(index, term, entry type, payload の長さ, payload のバイト列)` をハッシュする。暗号化されたエントリは WAL に保存した payload を使う。確定済み位置と末尾のハッシュを WAL 本体とは別の照合記録に保存し、起動時に再計算して比較してから再生する。同じ snapshot、index、term でも payload が異なれば照合に失敗する。未確定の末尾は照合の確定範囲にも復旧時の apply にも含めない。 [現行 WAL の snapshot 参照](../../internal/raftengine/etcd/wal_store.go)

確定済み範囲を延ばすときは、以前の位置とハッシュ、新しい確定位置と期待するハッシュを、[通常の Raft WAL 更新と中断復旧](#通常の-raft-wal-更新と中断復旧)の準備記録に含める。書き込みが途中まで残った場合も、前回同期した WAL と準備記録から更新を完了させてから再生する。

基点の更新には二つの経路がある。ローカルで snapshot を作って WAL を切り詰める場合は、[ローカル snapshot と WAL 境界の確定](#ローカル-snapshot-と-wal-境界の確定)に従い、物理復旧境界まで同じ確定記録で切り替える。ピアから受信した snapshot では、Raft が受理した同一系譜・同一グループの snapshot と後続確定済みログから、新しい基点と照合記録を作る。旧 WAL が持たない中間区間の復元は省ける。この記録は受信側の FSM・WAL と同じローカル世代で公開する。別系譜からの外部 restore には、外部 restore の初期化規則を適用する。

既存のレプリカでは、系譜、選択した snapshot の index `S`、信頼できる FSM の durable applied index `F`、`HardState.Commit`、適用規則の有効化 index `A` をローカルで照合する。snapshot が無ければ `S = 0`。復旧の到達点 `C` は `max(S, HardState.Commit)` とし、未確定の WAL 末尾は再生しない。ローカルの確定位置が `A` に届かない場合は保存された有効化証拠と矛盾する。選択した同一系譜の snapshot 自体が `A` 以後の確定状態と適用世代を証明するときは、`S` を確定位置の根拠にできる。`F > C`、必要な確定済み区間の欠落、系譜の照合不能では Raft の公開を止める。初回 snapshot 待ちの learner は、後述の同一参加世代の初期状態を検証した場合にだけ、通常の復旧と異なる待機経路に入る。 [ローカル Raft 復旧](../../internal/raftengine/etcd/wal_store.go)

| 選択したローカル snapshot | MVCC データの土台と再生範囲 | Raft 構成・HLC 等の復旧 |
|---|---|---|
| なし | 検証済みのローカル FSM を土台に `(F, C]` を再生する。FSM が欠けるか信頼できない場合は、明示的な復旧経路で土台を用意する。 | 検証済みの初期構成と WAL の先頭から、必要な構成変更と揮発系エントリを `C` まで再生する。先頭が切除済みなら各状態の検証済みチェックポイントと、その後の必要区間が要る。 |
| 旧 inline | 現行どおり本体を候補へ復元し、`(S, C]` を再生する。 | snapshot の ConfState とヘッダーなどを復元し、各状態のチェックポイント以降を `C` まで再生する。 |
| EKVT token で本体復元を省略できる | token と参照先の CRC を検証し、検証済みのローカル FSM を土台に `(F, C]` を再生する。 | 本体を復元しない場合も snapshot の ConfState とヘッダーを反映する。`(S, F]` の構成変更と揮発系エントリも、各状態の検証済み位置に応じて再生する。 |
| EKVT token で本体復元が必要 | token、参照先、CRC とヘッダーを検証し、本体を候補へ復元して `(S, C]` を再生する。 | snapshot の ConfState とヘッダーなどを復元し、各状態のチェックポイント以降を `C` まで再生する。 |

表で選んだデータの土台が `A` 未満なら、一時 v1 FSM で `A - 1` まで旧規則を再生し、`A` の有効化エントリを適用してから候補を v2 に変換する。土台が `A` 以後なら有効化の証拠を照合する。土台が v1 の場合は変換し、v2 の場合はその形式を使う。いずれも残りの確定済みログを `C` まで新規則で再生する。復元省略条件を満たす正規 v2 で再構築が不要な場合は、排他の下でその DB を復旧・同期し、交換を省ける。

管理状態は、Raft 構成と FSM のデータ適用位置を別々に追跡し、現行の構成変更フェンスと揮発系エントリの分類を使ってログ順に復元する。データに既に反映済みのエントリからは、必要な構成変更と HLC lease・バックアップ pin・read watermark の冪等な復元だけを行う。適用済みの MVCC 書き込みや DEK 更新は再実行しない。例えば `S=100`、105 番に HLC lease、`F=C=110` の場合、データの再生は空でも 105 番の HLC 上限を復元する。すべての状態について必要な WAL とチェックポイントを確認し、候補から稼働用 runtime へ引き渡すまでをローカル復旧とする。 [構成と揮発系エントリの再生](../../internal/raftengine/etcd/engine.go) [FSM の揮発系エントリの分類](../../kv/fsm.go)

### 照合・同期・公開

v1 のコピーは Pebble 自身の WAL を反映した view から行う。各 `(論理キー, commit_ts, payload, tombstone, expire_at)` をバイト上限付きバッチで変換し、同じ適用位置で変換元・先を全件照合する。TTL、Redis fence、論理キー索引、トランザクション、移行オーナーシップ、制御メタデータを既存の型で分類する。最終 commit TS、確定済み保持下限、GC の pending 保持下限は引き継ぐ。物理順に依存する GC の cursor と anchor は外し、起動後は同じ下限の先頭から再開する。 [コンパクションカーソル](../../store/lsm_compaction_cursor.go)

`C` までの復旧と構成・HLC・暗号状態の反映を終えた後、apply を停止した状態で、FSM の最後のデータ・メタデータバッチに対する明示的な同期を行う。候補は Pebble の `Flush` の完了を待ち、DB を閉じてから再度読み取り専用で開き、適用位置 `C` と形式を検証する。既存の v2 をその場で復旧した場合も `Flush` と検証を行う。`ELASTICKV_FSM_SYNC_MODE=nosync` でもこの同期を要求する。`Open` の復帰や `SetDurableAppliedIndex(C)` の no-op は同期完了の証拠に使わない。ローカル復旧で更新した Raft の永続状態・設定ファイルも同期する。 [現行の applied index 更新](../../store/lsm_store.go) [Raft の起動待ち](../../internal/raftengine/etcd/engine.go)

候補の comparer と恒久的な形式マーカーを置き、検証済みの復旧位置・系譜・有効化位置と、該当する署名済み変換証跡を結び付ける。交換前に、変換元・候補の世代、復旧位置 `C`、両方を復旧できる snapshot・WAL 参照を移行記録へ書いて同期する。復旧中に新規作成する Raft snapshot や設定ファイルは同じ候補世代に置き、正規パスが指す FSM の世代から参照する。交換確定まで旧 snapshot、WAL、設定と旧 FSM を保全し、起動時の Raft `Ready` による回収も止める。 [現行の snapshot 回収](../../internal/raftengine/etcd/engine.go)

候補ファイル・ディレクトリと親ディレクトリを同期してから、同じ親ディレクトリに置いた `fsm.db` と候補を原子的に交換する。交換後は親ディレクトリを同期し、正規パスを開き直して、形式・同じ世代・復旧位置・証跡を検証する。FSM と Raft の復旧結果が同じ世代を指すことを確認し、移行記録に確定を同期した後にだけ、排他を引き継いだ runtime が listen できる。PVC では交換とディレクトリ同期を事前検証する。空き容量には旧 DB、復元・変換中の DB、WAL と compaction の一時領域を含める。 [Linux の交換処理](../../internal/raftengine/etcd/bootstrap_baseline_swap_linux.go)

中断後は、物理形式の名前に加えて正規パスの世代を検証し、同じ世代が指す FSM と Raft WAL を組で選ぶ。旧世代が正規パスにある場合は、同じ系譜と復旧位置に対応する検証済み候補だけを続行対象とする。候補世代が正規パスにある場合は、準備記録との一致を確認し、**親ディレクトリを改めて同期し、正規パスを開き直して同じ世代を検証する。** 交換直後にプロセスが停止した場合、正規パスから候補マーカーが見えても親の同期が済んだとは限らない。HLC 等は、保存済みのデータ適用位置にかかわらず今回の起動で復元する。同じ世代の Raft 状態・残る復旧・同期・確定記録を確認するまで、旧復旧元の回収と listen を待つ。同期失敗、矛盾、確認不能では両方を保全する。確定した世代で新しい apply または永続化済みの成功応答を行った後は、旧世代への自動的な巻き戻しを許さない。

### 暗号化された移行と復元

物理キーが変わる場合は、旧キーを AAD として値を認証・復号し、同じ値ヘッダーの意味を保って新キーを AAD として再封入する。物理キーに結び付いた制御値にも、型ごとの認証規則を適用する。ローカル DB の変換、起動中の異形式 snapshot 復元、稼働中の異形式 snapshot 受信で同じ再封入契約を使う。送信側の旧 DEK は認証に、受信側が再封入用に認可した DEK は暗号化に使う。旧 snapshot を受け入れる期間は、対応する復号鍵も保持する。 [暗号 AAD](../../store/encryption_glue.go)

nonce の `node_id | epoch | counter` にグループ ID は入らない。互換リリースで、同じ実 DEK を共有する全グループに共通する writer ID の割当台帳を導入する。再封入用にはその DEK で一意な専用 `node_id` を予約し、通常 writer の登録時にも予約済み ID との衝突を検査する。同じ秘密鍵材料を別の参照名で使う場合も同じ割当範囲に含める。再封入するグループとレプリカへの事前認可には、DEK、専用 writer、グループ・系譜と用途を記録する。認可の根拠は異形式 restore の候補 DB に引き継ぐ。 [nonce の構造](../../internal/encryption/nonce_factory.go) [writer registry のキー](../../internal/encryption/registry.go)

専用 writer の未使用 epoch は、全グループ・ローカル移行と snapshot 復元で共通の台帳から払い出す。各試行は一つの epoch を排他的に消費し、最初の暗号化前に消費記録を同期する。候補を破棄しても払い戻さない。台帳は旧 PVC や snapshot と一緒に巻き戻らない領域に置く。新しい DEK での再封入はその鍵への認可・予約から始める。台帳の連続性を確認できない場合や epoch を使い切った場合は再封入を止める。起動前に利用できる認可と予約を互換リリースの稼働中に用意し、起動中に通常の Raft writer 登録やピア通信を待たない。これらの事前準備と再封入は試作の対象外。 [通常起動時の epoch 更新](../../internal/encryption/write_path_startup.go) [writer 登録](../../internal/encryptionwiring/registration.go)

非保護グループの暗号化済みログから復旧情報を作る場合は、`provision-mvcc-recovery` に `--encryption-sidecar` と通常の KEK ソースを渡す。サーバーは `ELASTICKV_MVCC_RESEAL_CONFIG` の、Raft データ領域外にある所有者専用の設定から署名済みの再封入認可と台帳を読み込む。通常 writer の登録から除外する `ReservedWriters` は、当該 DEK を使う全ノードに同じ内容を配布する。移行と復元はそれぞれ用途を指定して認可を選び、同じ DEK の別名でも台帳を共有する。過去の登録に予約済み ID がある場合は起動時に拒否する。

### 保護付きグループの署名済み証跡

既存の baseline digest は v1 の物理キーと値を物理順にハッシュする。署名済みの v1 証跡、対応する旧 snapshot または保全済み DB、および検証に必要な WAL を保持する。保護付きの変換では、同じローカル復旧位置 `C` を v1 と v2 で再生・同期し、全版と型別メタデータを照合する。論理 digest は、論理キーのバイト昇順・時刻降順の認証済み行と型別メタデータを、長さ付きの規範表現で計算する。複製ごとに異なる暗号文や再開用の物理カーソルは、型ごとに定義した正規化で扱う。 [物理 digest の算出](../../store/bootstrap_baseline_probe.go) [署名済み cut の照合](../../internal/clusterbootstrap/offline_store.go)

互換リリースの間に、グループの構成・系譜に束縛した当該レプリカの変換証跡用の署名権限を用意する。起動時のローカル signer は、既存の署名検証が信頼するレプリカの証明書と鍵を使い、変換証跡専用のドメインで署名する。署名対象は、元の署名済み cut の識別子と digest、グループ・系譜・レプリカ・構成、`A` と `C`、保持下限、両形式の ID と物理 digest、照合済みの論理 digest、候補の世代とする。元の cut から `C` まで再生した場合は、検証済み snapshot と使用した確定済み WAL 区間も結び付ける。起動時に必要な signer と検証情報をローカルで利用できることを、自動移行の有効化条件にする。 [既存の観測署名](../../internal/clusterbootstrap/observation_cli.go)

変換証跡に記録する物理 digest の入力は、同期・クローズした候補の Pebble に格納される全キーと値とする。形式マーカー、証跡への参照、署名済み証跡は候補と同じディレクトリ内の付属ファイルに置く。これらは Pebble キーとして挿入せず、物理 digest の入力範囲にも含めない。旧 v1 証跡は既存の digest 規則で検証する。交換直前に、候補の digest・世代・系譜と、マーカーが参照する署名の内容を照合する。証跡とマーカーを同期してから正規パスを交換する。 [既存 probe のハッシュ入力](../../store/bootstrap_baseline_probe.go)

署名後に候補を再作成した場合は、新しい digest と世代で照合・署名し直す。交換後の起動で証跡が欠ける、署名が無効、または系譜・世代が一致しない場合は、保全した正当な証跡を復元するか承認済みの復旧経路に渡すまで Raft を公開しない。通常の apply を始めた後は恒久マーカーに束縛した署名と系譜を検証する。同一系譜の snapshot 復元でも、受信側に保存した当該レプリカの変換証跡を引き継ぐ。

保護付きグループでは `ELASTICKV_MVCC_PROTECTED_BASELINE_DIR` の `group-<id>.baseline` と、元の baseline 準備で保持したバックアップを使う。既存のピア設定と required intent から baseline の構成を照合し、`provision-mvcc-recovery --protected-peer-config-dir` で受理済み manifest に束縛した WAL 復旧情報を作成する。再起動時は保護付き Raft admission の下で既存 WAL を同期し、ローカルの bootstrap 証明書の鍵で変換証跡を署名してから候補を公開する。この保護付き経路は同期ストレージを使う。


### 混在レプリカの Raft 適用規則

物理形式の変更と Raft 適用規則の変更には別の境界を置く。先に、v1 / v2 の読み取りと新旧の適用規則を実装した互換リリースを、投票メンバーと learner を含む全メンバーへ配布する。ストアと snapshot の出力が v1 の間に、新規の旧カーソル方式の昇格・削除ジョブを止める。既存ジョブは、`PromotionState.Cursor`、cleanup の継続位置、未適用のチャンクを含め、旧規則で完了させる。すべて完了した状態をグループで永続化し、旧方式の処理が残ったまま有効化エントリを適用できないようにする。 [昇格と保存カーソル](../../store/migration_promote.go) [履歴の削除](../../store/migration_cleanup.go)

全メンバーが対応済みになった構成で、グループ・系譜・構成と新しい適用規則の世代を Raft の有効化エントリ `A` に記録する。index `< A` は旧規則、index `> A` は新規則で適用する。新規則で旧方式の履歴チャンクを受理しない。各レプリカが `A` を適用した証拠を、その FSM と同じ適用単位で永続化する。後続の snapshot は系譜と有効化位置・規則の世代も保持する。移行有効化リリースではローカルに検証済みのこの証拠を読み、復旧計画と照合してから v2 に移る。

非保護グループでは `ELASTICKV_MVCC_ACTIVATION_DIR` に `group-<id>.trust.json` と `group-<id>.request.json` を配置する。信頼ファイルには `Group`、`Lineage`、Raft の数値メンバー ID ごとの Ed25519 公開鍵を `Members` に記載する。全メンバーに同じ信頼ファイルを配布する。要求ファイルには `Group`、`Lineage`、実際の `Configuration`、署名一覧を格納した `Authorization` を記載する。公開鍵と `Authorization` のバイト列は JSON 上で Base64 とする。

各投票メンバーと learner で互換リリースの配布と旧方式の履歴ジョブ完了を確認し、各メンバーの鍵で `sign-mvcc-activation --activation-dir <dir> --group <id> --raft-id <id> --signing-key <pem> --legacy-history-drained` を実行する。コマンドは既存の署名を引き継いだ要求を標準出力へ書く。出力を一時ファイルに保存してから要求ファイルを交換する。要求と現在の安定構成が一致し、全メンバーの署名が揃うと、リーダーが `A` を提案する。`A` のログが保持されている間に `provision-mvcc-recovery` でレプリカごとの復旧情報を用意する。復旧情報のあるグループでは `ELASTICKV_MVCC_ASYNC_STORAGE=1` で非同期 Raft を選択できる。

新規則では、同じ適用前の論理状態と同じエントリから、競合の判定、保持が保証された MVCC 版への変更、ジョブの進捗、FSM の応答が一致する。物理的に残存する回収可能な版は、ローカルの GC 進捗によって異なる。有効化前に、FSM の全変更系コマンドについて、版の選択、条件判定、進捗の算出が物理順・物理キー長・ローカルの GC 進捗に依存する箇所を確認し、論理規則かログに確定した入力で置き換える。

| 操作 | 両形式でそろえる適用規則 |
|---|---|
| OCC、トランザクションと条件付き更新の前提判定 | 同じ indexed batch の論理 view で、対象の論理キーに完全一致する版から、操作が指定する時点での可視版または最新 commit TS を選ぶ。v1 は物理接頭辞の範囲内で別の論理キーが出ても走査を継続し、v2 は同一キーのグループを seek する。TTL と tombstone の判定に同じ論理時刻・規則を使う。 |
| `DEL_PREFIX` | 対象・除外接頭辞をデコード済み論理キーに適用し、同じ view と時刻から可視キーを一度ずつ選ぶ。v1 は対象になり得る物理接頭辞の上端まで進む。v2 は対応する論理範囲を seek する。 |
| `PromoteVersions` と `CleanupVersions` | リーダーが Raft の読み取りフェンスと既存のジョブ・所有権ガードの下で、対象を論理キーのバイト昇順、同一キーの commit TS 降順で選び、対象版の一覧と進捗を新世代のコマンドに記録する。各レプリカは記録された版だけに対し、完全一致の読み書きで適用する。 |

履歴処理のコマンドにはジョブとソース系譜、開始時と次の論理カーソル、終端フラグ、各対象の `(論理キー, commit_ts)` と値・メタデータの照合情報を含める。昇格では対象版に対応する宛先キーも記録する。物理走査で観測したバイト数はリーダーのローカルの処理量として扱う。履歴チャンクの行数・バイト上限には、論理版の長さまたはコマンドの符号化長を使う。先に読んだ v1 物理範囲だけを根拠に論理カーソルを進めず、選択範囲と同じ順序で連続して確定した位置まで進める。新カーソルはこの論理順に束縛するため、ストア形式の切り替えをまたいで使える。

各レプリカは apply のバッチでジョブの現カーソル、所有権、対象版を検証し、変更と進捗、適用済み index を同時に確定する。先行エントリでジョブ状態が変わった古い計画は、共通の判定で再計画に戻す。履歴チャンクが前提にする版の集合と、欠落を許す条件は次節の規則で決める。

`a@110` と `a\x00@100` の状態に `startTS=105` の `a` への更新を適用すると、現行 v1 は先に延長キーを見て競合を見落とし得る。新規則では両形式とも `a@110` との競合を返す。現行の `DEL_PREFIX a\xff` でも `a@1` を先に見て `a\xff\xff@1` を見落とすことがある。さらに、冒頭の3版に `MaxVersions=2` を適用した場合、物理順では v1 と v2 が異なる2版を選ぶ。再生互換性と混在時の同一結果を確認するために、これらを有効化前後の検証ケースに含める。 [現行の OCC と接頭辞削除](../../store/lsm_store.go) [Raft FSM](../../kv/fsm.go)

### 履歴チャンクとレプリカごとの GC

履歴ジョブの計画前に、対象範囲・ソース系譜・構成に束縛した保持準備を Raft で記録する。各レプリカは排他の下で対象範囲の新規 GC を止め、その準備状態を同期してから、既存の pending 下限と確定下限を返す。全対象レプリカが準備した後、両下限の最大値以上を共通の保持下限 `G` として選び、同じ `G` を今後の GC の上限として確定する。ジョブが `G` より古い履歴を要求する場合は計画を発行せず、履歴不足としてジョブの準備を中断する。全対象レプリカが保持記録を永続化した後にだけ、リーダーがチャンクを選ぶ。構成変更や snapshot による参加時も、必要な版と保持記録を取り込んでから同じジョブを適用する。保持準備と確定済みの上限は再起動後にも引き継ぎ、ジョブが確定した終了状態に達するまで維持する。

この制約の下で昇格対象に選べるのは、ジョブの履歴範囲に入る `commit_ts > G` の版と、各論理キーについて `G` 以下の最新の残存版である anchor とする。anchor には値だけでなく tombstone・TTL の判定に必要な版も含む。v1 に残った古い物理走査区間の余分な anchor は昇格対象に含めない。論理範囲や所有権を変更する別のチャンクがこの前提を崩す場合は、同じジョブ状態の検証で計画を無効にする。

削除コマンドでは、厳密に照合が必要な版と、既に GC されていても同じ結果になる版を区別する。後者を指定できるのは、対象版の時刻が `G` 以下で、同じ論理キーにそれより新しく時刻が `G` 以下の保護された anchor があり、対象版を必要とする保持契約が無い場合に限る。ログには `G`、その保持記録、anchor の時刻と照合値を入れる。各レプリカが同じ保持記録と anchor を確認できれば、対象版がある場合は照合して削除し、欠落していれば削除済みとして同じ結果を確定する。進捗・応答・処理件数はログ上の対象版から計算し、ローカルで実際に削除した件数はメトリクスにだけ使う。昇格する版、必要な anchor、または欠落を許可していない削除対象が無い場合や、存在する版の照合値が異なる場合は、適用済み index を進めず復旧へ移る。

新規則の `CleanupVersions` は、**読み取り可能な範囲で、現行の保持契約を支える anchor や可視版の物理削除を拒否する。** 旧方式のフェンスなし cleanup から同じ削除を要求しても、全レプリカが同じ条件違反を返す。読み取り可能なキーを論理的に削除するときは、通常の MVCC 削除として commit TS に tombstone を書く。tombstone・期限付きの版も、それが古い値の再出現を抑えている間は同じ保護を受ける。以降の GC は、許可された読み取り時点の可視性を保ったまま古い版を回収する。 [現行の cleanup の構成・フェンス判定](../../kv/fsm_migration_configuration.go)

所有権移動済みの範囲などで anchor を物理削除できるのは、同じ系譜・ジョブ世代・対象範囲に対する永続的な読み取り・書き込みの遮断が適用時点で有効で、対象履歴を参照し得る既存の読み取り・pin も処理済みの場合に限る。各レプリカは同じバッチの変更前の view で遮断と対象版の証明を検証する。複数バッチにまたがって証明に使う anchor は、依存するチャンクが完了するまで維持する。リーダーが持たない余剰版は各レプリカが遮断された範囲で回収する。ローカル回収の件数は Raft 上の進捗や応答を変更しない。

レプリカの回収確認は、系譜・ジョブ世代・対象範囲・削除の確定位置に加え、レプリカ ID と **確認時のローカル FSM 世代**に束縛する。余剰版の除去を同期してから確認を保存・返信する。所有権の切り替えは、対象範囲を提供できるレプリカからの回収確認を集めて Raft で確定する。各レプリカが読み取りを再開するには、この確定に加え、現在のローカル FSM 世代で有効な自身の回収確認が必要になる。

snapshot 交換は旧世代の回収確認を失効させる。新世代の候補は対象範囲の読み取りを閉じた状態から始め、旧世代の確認や送信者のローカル確認を継承しない。新世代に対して余剰版を再回収・同期するか、snapshot に含まれる回収証明を候補の内容、範囲、削除の確定位置と照合し、候補自身の確認を同期してから読み取りを再開する。Raft の解除を既に適用済みでもこの条件を適用する。再起動後も、現在の世代と確認が一致するまで遮断する。読み取りの許可判定とその Pebble view の取得を世代の交換と排他にし、範囲にかかる走査、リーダー・follower の読み取りのどれにも同じ条件を適用する。

Go 実装では、確定済みの保持記録と同じ範囲の source fence を検証し、voter と learner の読み取り pin が排出されたことを確認してから、指定された論理キーの anchor とそれ以前の版を同じ Pebble バッチで削除する。anchor の時刻と論理値の digest、削除 index を Raft の制御値に保存する。snapshot 受信時には制御値と候補の残存版を照合する。レプリカごとの回収確認は FSM ディレクトリのローカルファイルに同期し、Raft snapshot の転送対象から外す。解除済みのジョブに同じ回収要求を再送すると、選択された世代の回収確認を取り直せる。

冒頭の3版を `G = 2^56` で GC すると、v1 は物理順で `a` の連続区間が分かれるため、`a@1` を残す場合がある。v2 は `a@2^56` を残して `a@1` を回収できる。`a@2^56` を保持している限り、`a@1` を削除する同じログを適用しても、どちらのレプリカも同じ進捗で継続する。`a@2^56` の物理削除は、読み取り可能な間は両方で拒否され、範囲を遮断した後なら両方で許可される。後者では、余剰版を回収するまで `a@1` は読み取りに現れない。 [現行 GC の anchor の選び方](../../store/lsm_store.go) [現行の履歴削除](../../store/migration_cleanup.go)

### Snapshot 互換性・新規 learner・ローリング更新

`EKVPBBL1` の物理行と `EKVSSTI1` の SST は v1 として読み取る。v2 出力には、キー形式を示す別バージョンのヘッダーまたは manifest を使う。異形式の入力は保持中の全バージョンと制御値を論理行として読み、受信側の形式へ変換する。SST の直接 ingest は comparer・キー形式・暗号の検証条件が一致する場合に限る。すべての restore で候補 DB に受信側形式の comparer と恒久マーカーを用意し、公開前に同期する。同一 Raft 系譜の snapshot は index・term、適用済み位置、有効化証拠を保持する。外部バックアップから別系譜を作る場合は、元の applied index と有効化証拠を引き継がず、先の系譜の初期化規則を用いる。 [旧ネイティブ snapshot](2026_05_25_implemented_snapshot_logical_encoder.md) [SST snapshot と外部 rebase](../../store/snapshot_pebble_sst.go)

#### 受信 snapshot の世代確定

稼働中の snapshot 受信と learner の初回復元も、**FSM と Raft WAL を同じローカル世代で確定する。** ローカル世代は Raft の term や learner の参加世代とは独立した、レプリカ内の復旧単位とする。現行の受信処理は先に FSM を復元し、後から WAL を保存する。この順序のまま旧 DB を回収すると、両者の間での停止により、再起動時に FSM の適用位置が旧 WAL の確定位置を超え、復旧元も失うことがある。 [現行の受信 snapshot と WAL 保存](../../internal/raftengine/etcd/engine.go) [現行の restore 後の回収](../../store/lsm_store.go)

1. `Ready` を所有する Raft ループで受信 snapshot を処理する。`MsgSnap` を native `Step` に渡す前に、他の `Step`・tick・提案・読み書き・回収を止め、先行する WAL・apply 作業とその完了通知を処理し切る。その時点の参加世代と term を確認してから `MsgSnap` を渡す。Raft が受理して発行した snapshot を含む `Ready` は交換処理に渡す。同期・非同期の両経路で、この `Ready` と付随するストレージ指示は交換処理だけが所有する。snapshot を含む `Ready` が発行されなければ、通常の `Ready` 処理に戻る。
2. 候補作成前に、受理された同一グループ・系譜の snapshot の index `N`、term、構成、有効化証拠、参照先、検証済み本体を固定する。同じ時点の有効な `HardState` を `Term`・`Vote`・`Commit` ごと固定する。`Ready.HardState` に更新がなければ、受理済みの直前の状態を使う。`C = max(N, HardState.Commit)` と、Raft が受理したログの最終 index `L` を求める。候補の `Storage` が新しい `RawNode` に渡せるよう、`N ≤ HardState.Commit ≤ L` を検証する。確定済みの `(N, C]` と未確定の `(C, L]` について、全エントリの index・term・型・payload を固定する。上限は Raft が受理したログで決め、`Ready.CommittedEntries` の配送単位から推定しない。必要な区間の欠落や不整合では公開を止める。
3. 固定した snapshot を候補 FSM に復元し、`(N, C]` を候補内で一度だけ適用して、`C` 時点の `ConfState` と HLC 等の管理状態を復元する。`(C, L]` は候補 WAL に保存し、確定や apply には含めない。候補を再読し、snapshot の基点、全 `HardState`、両区間の内容と終端を、固定した入力から求めた期待値と照合する。旧 WAL 用のハッシュチェーンは引き続き確定済み区間を対象とし、その照合記録を同じ基点・確定位置・末尾ハッシュと照合する。候補 FSM の適用位置が `C` であることを確認し、`C` の構成とあわせて世代に束縛する。候補から独立した準備記録に期待値と両世代の復旧元を保存する。候補一式、準備記録、各親ディレクトリを同期する。
4. 起動時移行と同じ原子的交換で正規パスを切り替え、親ディレクトリを同期する。正規パスを開き直し、同じ世代の FSM・WAL・照合記録、全 `HardState` とログ終端を準備記録から再検証する。その検証済みの世代から **新しい `RawNode` を `Config.Applied = C` で作る。** `Storage.InitialState` は照合済みの `HardState` と `C` 時点の `ConfState` を返す。`Storage` が提供する snapshot 自体の metadata は `N` 時点のものを保持する。新しい `RawNode` の適用位置、構成、FSM の適用位置が揃ったことを確認し、HLC 等を稼働用の状態に引き継ぎ、確定記録を同期してから受信と後続 apply を再開する。読み取りには現世代の回収確認も適用する。 [現行の RawNode の構成](../../internal/raftengine/etcd/engine.go) [非同期ストレージの境界](2026_10_30_partial_raft_async_storage_writes.md)

元の snapshot を含む `Ready` の永続化・適用は交換処理が一度だけ完了させる。退役する `RawNode` に対してその `Ready` を `Advance` したり、対応する `MsgStorageAppendResp`・`MsgStorageApplyResp` を届けたりせず、入れ替えとともに退役させる。同じプロセス内で `RawNode` を作り直すたびに新しいローカル実行系 ID を割り当てる。ワーカーの指示と結果は実行系 ID と要求 ID に束縛し、Raft ループが引き渡し前に照合する。退役した実行系の結果は新しい `RawNode` や WAL に反映せず、現実行系の同じ要求も一度だけ消費する。 [現行の確定済みエントリ適用](../../internal/raftengine/etcd/engine.go)

再構築直後は適用済み位置と照合済みの `HardState.Commit` がともに `C` で、適用待ちの列は空である。以後は、同じ実行系が認可した WAL 更新の同期・再読・確定を完了したときに、実行系 ID、更新番号、同期・再読した WAL の境界、全 `HardState`、旧確認済み commit から新 commit までに新しく確定したエントリ列を束縛する完了記録を発行する。`confirmCommit` はその実行系の未消費の完了記録から `HardState` とエントリ列を取り出し、適用待ちの列を進める。`Ready.Entries` が空で `HardState.Commit` だけが進む場合も、対象区間は再読した WAL の既存の末尾から取り出す。退役した実行系、別の更新番号、同じ更新の再通知を拒否する。完了記録は次の WAL 更新を受け付ける前に一度消費する。commit が変わらない更新では空のエントリ列を消費し、FSM apply の完了は待たずに次の WAL 更新を受け付けられる。

`Ready.CommittedEntries` や非同期 apply の要求は、適用済み位置の次から始まり、末尾が照合済み commit 以下で、index・term・型・payload が適用待ちの先頭部分と一致する場合にだけ適用する。先に届いた要求は WAL 照合の完了を待つ。重複・欠落・内容の不一致では処理を止める。この照合を通常データと構成変更の分岐より前に行い、先頭部分の適用中は同じ範囲を別の作業に渡さない。適用が成功した分だけ列から除く。

交換中の停止から復旧するときは、正規パスが指す世代の準備記録と照合し、FSM・WAL を同じ世代から開き直す。受信は、親ディレクトリの再同期、管理状態の復元、新しい `RawNode` の作成、確定記録の同期が完了してから始める。切り替え前なら旧世代、正規パスが交換後の組を指す場合は照合した新世代から復旧する。組が一致しなければ両世代を保全して公開を止める。

トランスポート ACK は enqueue の受理を表す。snapshot を含む旧 `Ready` から取り出した適用応答を返す場合は、該当する term・相手の参加世代と、応答が示す index を新世代が耐久化済みであることを検証し、公開後に一度だけ送る。応答が失われた場合は、新しい `RawNode` が現在の heartbeat・append・snapshot の再送に応答する。learner の初回同期通知には、後述する learner の手順を使う。

#### ローカル snapshot と WAL 境界の確定

定期 snapshot と非同期の構成変更チェックポイントは、通常の WAL 更新と同じ書き込み順序と更新番号を使う。先行する更新の確定を待ち、後続の WAL 準備を止めてから、Raft の所有ループが対象の FSM view を固定する。

定期 snapshot では、apply と排他の下で、現在の実行系 ID、ローカル FSM 世代、公開適用位置 `S`、同じ位置の固定 FSM view と対応する `ConfState`・peer メタデータを一緒に取得する。チェックポイントの認可時に実行系・世代・公開適用位置が取得時と一致することを確認し、snapshot の本体・参照・メタデータをその view に束縛する。位置が進んでいた場合は古い取得結果を破棄して取り直す。認可後に apply が進んでも、保存には認可済みの固定 view を使う。 [現行のローカル snapshot 保存](../../internal/raftengine/etcd/wal_store.go)

通常のデータ apply には、確定キューから構成エントリの手前までを渡す。`EntryConfChange` と `EntryConfChangeV2` は、同じバッチの途中にあっても構成変更ハンドラーに渡す。非同期構成変更でチェックポイントを作る場合は、公開済み位置が `S - 1` のまま、照合済みの確定キューの先頭にある構成エントリ `S` をフェンス下で処理する。同じ実行系・FSM 世代で `S` の FSM view、処理中の `ConfState` と peer メタデータを固定する。チェックポイントの確定と WAL 完了記録の消費までは、フェンス付き経路が `S` のエントリを保持する。所有ループはその後にだけ `S` の構成と適用位置を公開し、apply ワーカーの `applyCursor` を進めて、処理済みのエントリをキューから外す。 [現行の構成別適用経路](../../internal/raftengine/etcd/engine.go) [現行の非同期構成変更](../../internal/raftengine/etcd/engine_storage_pipeline_configuration.go)

snapshot の `.snap` と参照先の FSM ファイルを排他下で所定の名前へ配置し、それぞれのファイルと、それぞれの親ディレクトリを同期する。新しく作った親ディレクトリはその名前を保持する上位ディレクトリも同期する。この後、旧チェーンの `S` のハッシュ、検証済みファイルの参照・digest、Raft の snapshot マーカーの内容、直前の復旧境界を含む認証付き準備記録を公開・同期する。ファイル名の耐久化と準備記録の同期を終えた後に WAL にマーカーを書き、WAL を同期・再読する。`SaveSnap` に相当する保存も、ファイルとマーカーの書き込みを分けてこの順序に従う。 [FSM ファイルの配置と同期](../../internal/raftengine/etcd/fsm_snapshot_file.go)

マーカーの index・term・構成を snapshot メタデータと照合し、`S` から現在の確定位置までの論理チェーンと、Raft が保持する未確定末尾を新しい基点に結び付ける。snapshot ファイルの参照と digest、照合済みマーカー、新しい論理基点、マーカーを含む WAL の物理終端と復旧に必要なセグメント一覧を **一つの確定記録** に保存する。この記録と親ディレクトリの同期で切り替えを確定し、次の通常更新はこの記録を境界として使う。`Storage.Compact`、WAL の `Release`、snapshot や WAL セグメントの回収は確定後に行い、最新の確定記録と、その記録を基に作る準備記録が参照するファイルを保全する。

起動時は排他の下で準備記録を処理してから、snapshot の選択と WAL の通常再生に進む。準備記録だけが残った場合は、前回の確定記録を基点に、旧物理境界からマーカーを再適用する。保存済み snapshot ファイルと再照合してから新しい組を確定する。確定後に停止した場合は新しい組を選び、後続の通常更新の redo にもその組の境界を使う。通常稼働中に送信用 snapshot を選ぶ場合も、確定記録で公開された組を参照する。

#### 認証済み WAL の起点

認証付き WAL 更新を使う世代では、最初の WAL 更新と Raft の受信を許す前に、認証済み確定記録の起点を確定する。起点は連番 0 とし、グループ・系譜・レプリカ・ローカル世代、snapshot と WAL マーカーの基点または基点なしの明示、全 `HardState`、実レコード終端と必要なセグメント、確定済み・未確定ログの照合値を含む。選択する WAL を同期・再読して起点と照合し、認証付きの記録と親ディレクトリを同期する。最初の通常更新はこの起点を直前確定記録として参照する。

- **旧 WAL の導入。** 互換リリースで確立した系譜とローカル復旧元を、排他下で検証してから起点を作る。鍵の管理領域に保持する導入状態へ、導入途中の基点の識別子を先に同期し、起点確定後に導入済みと記録する。中断時は同じ識別子に対応する起点の作成を完了させる。導入済みの世代で記録が失われた場合は公開を止める。
- **初回 snapshot 待ちの learner。** 空の FSM と初期 WAL と同じ世代で、`Commit=0` の初期 `HardState` と実レコード終端を照合し、起点と待機記録を同期する。これを終えてから heartbeat を受信する。途中で term だけが進んだ場合も、直前の認証済み確定記録を起点に通常の更新と復旧を行う。
- **受信 snapshot による世代切り替え。** 新しい世代の準備記録に候補 WAL の起点を含め、候補を同期・再読して照合する。親ディレクトリの同期後、起点を含む新世代の確定記録を同期してから受信と通常更新を許す。中断後は選択した世代の記録を使う。

同じ WAL 世代の再起動では、認証済み記録の最新の確定境界を照合して再開する。起点や連番を初期化し直すのは、認可された新しい世代を確定するときに限る。

#### 通常の Raft WAL 更新と中断復旧

通常の `Ready` でも、`HardState` のみの更新や未確定末尾の置換を含め、一つの WAL に対する準備から確定までを順序付ける。WAL を変更する前に、グループ・系譜・レプリカ ID・ローカル世代、更新番号と直前の確定記録の識別子、前回確定時の WAL セグメント・実レコードの終端オフセット・照合値、Raft が認可した更新レコードの全内容と順序、更新後の全 `HardState`・ログ終端・両区間の照合値を準備記録に保存する。エントリには `index`・`term`・型・WAL に渡す payload を含める。準備記録は一時ファイルを同期してから正規名に置き、親ディレクトリを同期する。その後に WAL へ書き、確定までは前回の終端までを含むセグメントを回収しない。正規の準備記録が作られる前に中断した場合は、一時ファイルを外して前回確定時の WAL を使う。 [現行の WAL 永続化と起動時回復](../../internal/raftengine/etcd/wal_store.go)

準備記録と確定記録の完全性は、WAL と同じデータディレクトリに置かないレプリカ専用鍵を使った HMAC-SHA-256 で確認する。バージョン、レコード種別と鍵 ID を含む正規化した全フィールドにタグを付ける。準備記録のタグは Raft の所有ループが更新を認可した後に作る。復旧時は、まず直前の確定記録を認証し、準備記録のタグとグループ・系譜・レプリカ・世代、直前記録への参照、次の更新番号を検証してから redo に渡す。ログと期待値を同時に置き換えても、元のタグでは認証できない。鍵は起動時に WAL を開く前から参照できるものを使い、鍵 ID に対応する検証鍵は記録の回収まで保持する。鍵の侵害と、WAL・認証済み確定記録を一式そろえて過去の状態へ巻き戻す操作は、この完全性検証の対象外とする。

通常経路は WAL の明示的な同期後に再読し、準備記録の更新後の期待値と照合する。 snapshot の基点が同じ間は認証済みの digest を再利用し、WAL の既存の物理境界と追記されたレコードを照合する。snapshot の本体は起動時、復旧時、または基点の更新時に検証する。そのときに検証した物理セグメント、終端オフセットと照合値を確定記録に保存して同期し、次の更新の境界にする。その位置の耐久化に依存する応答・後続の WAL 更新・FSM apply はここまで待つ。照合値の計算には、前回までの確定済みチェーンと、変更された末尾のレコードを用いる。

未確定の準備記録がある状態で再起動した場合は、排他の下で、前回確定時のセグメントと終端までのバイト列を照合する。準備記録の認証と更新前の境界の照合に成功したら、正規 WAL をその場で repair する前に、その境界までを別ディレクトリに複製し、準備記録に保存した更新レコードを順に適用する。途中まで書かれた更新は、新しい WAL の入力から外れる。例えば、未確定末尾 `[101:a]` を `[101:b, 102:c]` に置換する途中で `101:b` だけが残っていても、`[101:a]` までの確定済みの物理境界から再適用すれば、認可済みの `[101:b, 102:c]` に復元できる。ここでの物理境界は前回同期した WAL の終端であり、`HardState.Commit` より後のログも含む。

再構築した WAL を同期・再読し、期待する全 `HardState`、両ログ区間の内容と終端に一致することを確認する。同じローカル世代の WAL ディレクトリを原子的に交換し、親ディレクトリと、新しい物理境界を含む確定記録を同期してから WAL を公開する。新しい WAL にも前回の物理境界までのバイト列が残るため、交換直前・直後に再び中断しても、準備記録が未確定なら同じ境界から作り直せる。WAL の準備記録を処理し、現在の適用位置と構成で `RawNode` を再構築し、必要な同期を終えてから listen する。保存済みの準備記録や前回の境界を検証できない場合は復旧元を保全して公開を止める。

#### 新規 learner の初回同期と再起動

既存グループに新規 v2 learner を加える場合は、グループ・系譜・`A` に、当該 ID の最新の追加 index `J` と参加世代を結び付けた参加情報を使う。空の FSM と初期 WAL を作る前に、その参加情報と「初回 snapshot 待ち」を永続記録する。空の v2 FSM と初期 WAL を同じ世代として初期化・同期してから受信を始める。待機中に native Raft に渡せるのは、有効な snapshot と受信に必要な制御通信に限る。耐久化済みの接頭辞が空の間は `Commit=0` の heartbeat だけを処理し、`MsgApp`、`Commit>0` の heartbeat、正の index の成功を返す応答を遮断する。初回同期を要求する制御応答は `Match` を進めない。初回の確定後は、同じ参加世代に耐久化した位置までの応答と、通常の後続ログを許可する。

初回 snapshot の前に再起動した場合、ローカル WAL があっても、同じ参加世代の待機記録と一致し、確定済みエントリや適用済み snapshot が無い初期 WAL なら待機を再開する。制御通信で進んだ term はその WAL から取り込む。初期化の途中なら、既にあるファイルの参加世代を検証してから不足分だけを作る。古い参加世代、待機記録なしで既に存在するデータ、待機中なのに同じ世代として確定した commit を説明できないデータは、この方法で初期化しない。 [現行 learner の初期 WAL](../../internal/raftengine/etcd/wal_store.go)

送信側は learner 追加を Raft で適用する際に、グループ・系譜・learner ID・参加世代・追加 index `J`・下限 `max(A, J)` に束縛した初回 snapshot 要求を、構成変更と同じ適用単位で保存する。同じ ID を再追加するときは新しい `J` と参加世代を割り当てる。要求は Raft snapshot と WAL による復旧に引き継ぐ。leader 就任時は、確定済み構成と未完了の要求を復元し、該当する learner への処理を再開する。

参加世代を管理する peer が送信元または宛先になる Raft メッセージには、グループ・系譜・送受信 ID と各参加世代を、発行時に認証済みの通信経路のメタデータとして束縛する。通常の `MsgApp`、`MsgAppResp`、heartbeat とその応答、snapshot を含む。返信は受信時に検証した世代を引き継ぐ。受信側は enqueue 前の認証に加え、所有ループから `RawNode.Step` に渡す直前にも、その時点の構成または検証済みの初回参加情報と照合する。待機中の learner からの append 成功応答は、同じ参加世代の耐久化済みログまたは snapshot が裏付ける位置だけを native Raft に通す。この裏付けは認証済み learner が耐久化後にのみ発行する応答に求め、leader 側で確認できるまでは `Match=0` を維持する。同じ ID の削除・再追加では `Match` をゼロから始め、旧世代の遅延応答を除外する。世代付きメタデータを処理できる互換リリースが揃ってから、この参加手順を有効にする。 [現行の受信経路](../../internal/raftengine/etcd/engine.go)

leader はこの要求から対象を含む適格な snapshot を選択し、無ければ作成する。通常の append が可能な場合も送信を開始できるように、etcd/raft の `RawNode` に明示的な送信入口を追加する。`WithProgress` はコピーの参照に使う。`RawNode` を所有する Raft ループで leader term・現在の参加世代・snapshot の適格性を再検証し、同じ処理内で対象の `Progress` を `StateSnapshot` に移し、index を `PendingSnapshot` に設定して `MsgSnap` を発行する。通常の snapshot 送信も同じ発行処理を通し、送信中の同じ peer に別の試行を重ねない。 [現在の snapshot 送信条件](../../internal/raftengine/etcd/learner_snapshot.go)

各 `MsgSnap` には、発行時のグループ・系譜・peer ID・leader term・参加世代・snapshot index・試行 ID を、送信側の `Ready` から送信結果までローカルのメタデータとして付随させる。試行 ID は同一 term 中の再試行や ID の再追加でも再利用しない。送信結果を受け取った Raft ループは、現在の leader term、参加世代、保留中の試行がすべて一致し、`Progress` が `StateSnapshot` で `PendingSnapshot` が一致する場合にだけ `RawNode.ReportSnapshot` を呼ぶ。この照合は成功・失敗の両方に適用し、不一致なら `Progress`、再試行時刻、未完了要求を変更しない。`Progress` が snapshot 待ちを離れた場合、脱退、または leader 交代では古い試行を失効させる。新 leader は複製済み要求から別の試行を開始する。 [現在の送信結果処理](../../internal/raftengine/etcd/engine.go)

初回同期の完了確定は、複製された初回同期要求を終了させる。同じ参加世代への送信が進行中なら、ローカルの試行と native `Progress` を結果処理まで保持する。結果の照合には現在の参加構成を使うため、初回同期の要求が完了済みでも、現行試行の成功・失敗で `ReportSnapshot` を呼べる。失敗・タイムアウト時も現行試行と照合し、`Progress` を進めて通常の追従を続ける。初回同期要求からの新規試行は、要求が未完了の場合に限る。

送受信側とも、初回 snapshot の `N >= max(A, J)` と当該 ID の参加世代を検証し、旧参加世代の snapshot は enqueue 前に拒否する。learner は、要求の識別情報、snapshot の index・term、復元先のローカル FSM 世代を束縛した完了通知の内容を、初回の FSM・WAL の確定記録と同じ世代で保存する。交換前の中断なら待機世代、交換後なら検証・同期した復元世代へ再開する。確定後に後続ログを適用でき、保存済みの通知を認証済みの通信経路で現在の leader に送信できる。応答の喪失や leader 交代に備え、同じ参加世代では再起動や後続の snapshot 交換を経ても初回の完了記録を維持し、要求が再送されたら同じ通知を返す。 [snapshot 受信 ACK](../../internal/raftengine/etcd/grpc_transport.go)

leader は通知を受信してから、認証された送信元、現在の参加要求と通知のグループ・系譜・learner ID・参加世代・`J`、snapshot の下限、通知が示す復元世代を検証し、検証済みの通知を含む完了エントリを提案する。通知が durable install 後にだけ発行されることは、受信側実装と認証済みピアを信頼するモデルの前提とする。Raft 適用では、ログ上の通知とその時点の参加要求を照合し、対応する完了または脱退が確定したときに要求を取り除く。同じ参加世代で同じ完了通知を再適用したときは、保存済みの完了結果を使う。検証済みの提案が leader 交代をまたいで確定する場合にも、同じ適用条件を使う。トランスポート ACK は送信結果として扱い、完了の提案には使わない。新規クラスタを全メンバー v2 で作る場合は、v2 の新規則を初期世代とする。

Go 実装では、ローカル FSM に既に保存された同じ参加要求を基に、受信 snapshot の index、term、復元先の世代を認証付き交換記録に含める。次の snapshot でも参加要求が同じなら最初の完了証跡を引き継ぐ。受信 snapshot の構成に対応するピア一覧も同じ記録に含め、ピア一覧ファイルの更新前に中断した場合はそこから復旧する。完了通知の自動送信には `ELASTICKV_MVCC_LEARNER_SIGNING_DIR` の `group-<id>.pem` を使い、起動時の信頼設定に登録したローカルレプリカ鍵と一致する場合に署名する。新規 learner では、既存グループが確定した `Request` と `Activation` の JSON を `provision-mvcc-learner --enrollment-file` に渡す。起動時に Raft データ領域外の provision と待機 WAL を照合する。待機中に送信する既知メンバーに既存の参加世代がある場合は、enrollment の `SenderGenerations` に指定する。Raft 通信でこの参加手順を使う前に、当該グループの全レプリカに `ELASTICKV_MVCC_RAFT_PEER_AUTH=1`、共通の公開鍵設定、各レプリカ自身の署名鍵を配布する。初回 snapshot の候補では `A` と参加要求を公開前に照合し、通常通信でも送受信元の参加世代と署名を enqueue 前と Step 直前に検証する。

Kubernetes では、必要な空き容量・バックアップと復旧試験を確認し、`A` の適用を永続化したレプリカをクォーラムを保ちながら 1 台ずつ再起動する。各台の復旧位置の追い付きと readiness を確認してから次へ進む。アダプター向けバックアップ出力は一部の内部キーとバージョンを省略するため、起動時の変換元には保持中の全版を含む物理 FSM、またはローカル Raft 復旧で再構築した FSM を使う。

保護付きグループの learner は、必須マーカーと既存グループの署名済みベースラインを検証し、マニフェストの digest、保護ポリシーの下限、learner の証明書ピンを待機 WAL の認証済み記録に含める。初回 snapshot の候補では、参加要求と `A` に加え、適用済み保護ポリシー、マニフェスト、Raft 構成、learner の証明書ピンを照合する。既存レプリカの v1 からの変換はローカルの署名済み証跡を保持し、新規 learner のインストール証跡は初回 snapshot の世代記録に保存する。完了通知には learner から voter への専用の相互 TLS セッションを使い、受信した署名付き payload を Raft 提案の許可に束縛する。

保護付きグループでは、mTLS と専用 startup token で認証した controller が、事前に証明書とアドレスを登録した候補を `RaftAdmin.AddLearner` で追加する。Raft は予約を確定し、構成変更と同じ FSM バッチに追加証跡と初回同期要求を保存する。確定応答の `mvcc_enrollment` は `provision-mvcc-learner --enrollment-file` に渡す JSON である。現在の追加経路は暗号化を構成していない保護付きグループを対象とする。保護付きグループの昇格・脱退の操作には別の認可が必要である。

leader は ReadIndex で追加証跡と現行の保護ポリシーを再確認し、現行 term、ピアの参加世代、TLS セッションと両端の boot nonce、要求と応答の nonce に束縛した catch-up grant に署名する。双方が同じ grant を確認した接続で初回 snapshot と追従メッセージを受理する。待機中のローカル Raft では grant に束縛した受信だけを認め、通常の読み書き用 admission は閉じる。受信側は snapshot の候補で参加情報を再検証する。交換前に旧参加世代のセッションを失効させる。FSM・WAL と親ディレクトリの同期後に再構築した RawNode の状態を反映し、その状態で新しい参加世代を公開してから、保存済みの完了通知を送る。 [保護付き Raft の認可設計](2026_10_30_proposed_raft_catalog_bootstrap.md)


### Lean による安全性の検証

[MVCCMigrationSafety.lean](../../lean/MVCCMigrationSafety.lean) は、回収後の読み取り、受信 snapshot の世代確定、通常 WAL の中断復旧、Raft 実行系の引き継ぎ、learner の初回同期を状態遷移として定義する。クラッシュ、再起動、遅延した通知、leader 交代を遷移に含め、到達可能な状態について次を証明する。

| 対象 | 定理で確認する条件 |
|---|---|
| 回収後の可視性 | `Visibility.noRetiredRead` は、旧版が残る snapshot や、古い確認に基づく Raft 上の解除を許したモデルでも、許可された読み取りが回収対象の版を返さないことを示す。`formerGenerationCannotConfirm` は、その後に何度再起動・交換しても以前の FSM 世代の確認を受理しないことを示す。 |
| 受信 snapshot と旧 WAL | `SnapshotRecovery.preparationMatchesAdmission` は、候補 WAL を認可済み snapshot、全 `HardState`、確定済み・未確定の両区間に束縛し、旧 WAL 用の照合記録を基点と確定済み区間に束縛する。`changedSnapshotCannotPrepare`、`changedPayloadCannotPrepare`、`changedHardStateCannotPrepare`、`changedUncommittedSuffixCannotPrepare` は、照合記録を候補に合わせて変更しても認可入力との差があれば準備を拒否することを示す。`canPrepareAcrossGap` は旧 WAL の中間区間を使わずに準備できることを示す。`selectedFromOneGeneration` と `recoveryCannotReceiveBeforeRelisten` は、中断後に同じ世代の組を選び、親同期、再オープン、管理状態の復元、実行系の再構築、確定記録の同期を経て listen するまで受信しないことを示す。 |
| ローカル snapshot と WAL | `NativeHandoff.pinPublishedViewMatchesRuntime` と `publishedCheckpointUsesPinnedAppliedView` は、定期 checkpoint の capture と認可を同じ実行系・世代の公開適用位置と、その位置で固定した view に束縛する。`publishedCheckpointCannotRunAhead` は commit が進んでいても公開適用位置を超える定期 checkpoint を拒否する。`readyApplyRejectsConfiguration` は、構成エントリを含むバッチをフェンス取得前から通常 apply で拒否する。`pinFencedViewMatchesRuntime`、`fencedCheckpointUsesPinnedNextView`、`activeConfigurationFenceBlocksReadyApply`、`fencedApplyRequiresCommittedCheckpoint` は、フェンス下の次の確定済み構成エントリを保持し、確定後に公開することを示す。`WALUpdate.checkpointPrepareRequiresSyncedNames`、`localSnapshotCommitsOneBoundary`、`checkpointReleaseRequiresPublishedBoundary`、`nextUpdatePinsPublishedCheckpoint` は、ファイル名の同期、マーカーと論理基点・物理境界の一体確定、その後の回収と次回更新を検証する。 |
| 通常 WAL の中断復旧 | `WALUpdate.interruptedPreparedUpdateRecovers` は、準備済みの更新が書き込み・再構築・同期後のいずれで止まっても、前回同期した境界と保存済みの更新から期待する WAL へ到達できることを示す。`unverifiedBoundaryCannotRebuild`、`alteredJournalCannotRebuild`、`invalidJournalAuthenticationCannotRebuild` は、境界が異なる場合と、認証済みの内容と準備記録が異なる場合に redo を拒否する。`publicationUsesAuthorizedWAL` は公開が認可された更新結果に限られることを示す。 |
| Raft 実行系の引き継ぎ | `SnapshotRecovery.rebuildUsesAppliedConfiguration` は、新しい実行系が選択した世代の適用位置・構成・`HardState` を使うことを示す。`NativeHandoff.installedBoundaryRetainsSelectedCheckpoint`、`installedEmptyBoundaryHasNoCheckpoint`、`boundaryWithDifferentSnapshotCannotInstall` は、選択した snapshot・マーカー・物理終端を認証済み境界まで引き継ぎ、基点が異なる境界を拒否し、空の起点は基点なしとして扱う。`unanchoredRuntimeCannotAuthorize` と `authorizationUsesAuthenticatedPredecessor` は、後続更新が現在の確定記録を参照することを示す。`confirmCommitUsesSynchronizedReadback`、`changedReadbackEntriesCannotConfirm`、`confirmCommitConsumesReceipt` は、同じ実行系で認可・同期・再読した更新の内容だけを使い、差し替えや再消費を防ぐ。`noRetiredReadyOrStorageReply`、`noReadyCanReplayRecoveredPrefix`、`storageReplyCannotBeConsumedTwice` は旧実行系の作業と再適用・応答の二重消費を防ぐ。`readyAppliesOnlyCertifiedPrefix` と `readyCannotExceedCommit` は適用内容と確定位置の上限を確認する。 |
| Learner の初回送信 | `Learner.pendingSurvivesLeaderChanges` と `canDispatchAfterRetries` は、未完了要求が leader 交代などを経ても残り、適格な snapshot が利用できれば append の可否にかかわらず新しい試行を始められることを示す。`retryUsesNewAttemptSequence` と `staleReportCannotChangeProgress` は、古い送信結果が現行の試行を変更しないことを示す。`oldParticipationCannotAdvanceMatch`、`waitingMatchCannotAdvance`、`waitingCannotAcceptCommittedHeartbeat` は、旧参加世代の応答が `Match` を変更せず、空の初回待機世代は正の `Match` や commit を受け入れないことを示す。 |
| Learner の完了 | `Learner.verificationRequiresDeliveredReceipt`、`receiptForOtherInstallCannotVerify`、`cannotCompleteWithoutReceiptVerification` は、受信した通知を耐久化済みの復元記録と照合してから完了を確定することを示す。`obsoleteParticipationCannotComplete` は旧参加世代の通知を拒否し、`leaderChangeCanReplayReceipt` は新 leader で完了を再試行できることを示す。`completionKeepsCurrentReport` と `repeatedCompletionIsNoOp` は、完了が先に確定しても現行試行の結果を処理でき、同じ完了の再適用で状態が変わらないことを示す。 |

モデルでは一つの系譜・対象範囲と、一つの learner ID の再試行・再参加を追跡する。読み取り許可と同じ世代の view の確保、Raft の認可入力、管理状態と `C` 時点の構成を求める再生処理、認証済みピアの動作、ファイルシステムの同期と交換を前提とする。`NativeHandoff` の構成変更遷移は、チェックポイントを作る非同期経路を表す。チェックポイントの要否は構成変更ハンドラーが決める。WAL の物理終端はレコード順の境界で表し、準備記録のタグは認証が束縛する元のレコード全体として表す。実行系の更新認可、WAL の同期・再読後の確定、`confirmCommit` は別の遷移である。`confirmCommit` のエントリ列は、照合済み WAL の確定区間を抽出して得る。HMAC と digest の実装、WAL セグメントのバイト境界、同期・公開の実装順序は、統合・中断試験の対象とする。送信側は native `Progress` を現行試行と `Match` で表し、learner の初回インストールは耐久化済みのローカル世代と snapshot 位置を示す。証明の対象は有限の遷移列における安全性と、前提が揃った場合の再試行である。

```bash
cd lean
lean MVCCMigrationSafety.lean
```

### 本番実装の受け入れ条件

- 同じログを両形式に適用し、各 index で OCC と条件付き更新の応答、接頭辞削除、履歴の昇格・削除の進捗、保証対象の版を照合する。旧 WAL、混在中のリーダー交代、異なる GC 下限と pending 状態、リーダー選択前に GC 済みの余剰版、保持準備中の再起動と構成変更を含める。`a@1` を回収済みのレプリカと保持するレプリカでリーダーを入れ替える。読み取り可能な範囲では保護版の物理削除が両者で拒否され、範囲を遮断して保護版を削除した後も古い値が見えず、処理件数・進捗が一致することを確かめる。
- snapshot なし、旧 inline、EKVT token の復元・省略、外部 rebase を試す。`F=C` で `F` 以下に HLC lease・バックアップ pin・watermark・構成変更がある場合も正規の runtime が同じ状態を復元し、既存のデータ適用を重複させないことを確認する。旧 WAL は、同じ基点と index・term で payload のみ異なる WAL への差し替えを拒否することと、照合準備・WAL 同期・照合確定の各境界で中断した場合に正当な確定位置から再開できることを試す。
- 変換、ローカル WAL 再生、FSM と Raft 側の同期、交換、親ディレクトリ同期、正規パスの再オープンを止めている間に、Raft ピアが接続できずログや snapshot が受信・スプールされないことを確かめる。`nosync` の最終バッチと、交換直後・親同期前のプロセス終了を含めて中断する。再起動経路でも親同期を一時停止し、旧復旧元が保全され、listen が始まらないことを確認する。その後、同じ世代で適用済み index・保証対象の版・HLC 等が復元され、最初の受信ログが正規 v2 に適用されることを検証する。
- **通常の snapshot 受信統合試験。** `MsgSnap` の前後で他の `Step` を止め、現行の etcd/raft の二つの分岐を試す。手元のログの index・term と一致する場合は commit が `N` まで進み、snapshot 交換を行わない。復元が必要な場合は、snapshot を含む `Ready` から `C = N = L` で交換する。稼働中と learner 初回の両方で候補作成、各同期、交換、親同期、確定記録、応答の境界で止め、FSM と WAL が同じ世代から復旧することを確認する。同期・非同期の両方で、旧 `Ready` と遅延した両種の `MsgStorage*Resp` を新実行系に渡さず、現実行系の応答も一度だけ消費することを試す。
- **引き継ぎの固定入力試験。** snapshot 受信 RPC を使わず、一般の引き継ぎ処理に `N < C < L` の認可済み入力を注入する。`(N, C]` には joint configuration の開始・終了、管理状態と通常の FSM 更新を入れ、`(C, L]` には未確定ログを置く。新しい `RawNode` が `C` の `ConfState` と適用位置を使い、`C + 1` は照合済み commit が進むまで適用しないことを確かめる。Lean の `FixedHandoffInput` は `N = 100`、`C = 102`、`L = 103` を入力する。snapshot 本体だけが異なる認証済み境界を拒否し、同じ実行系でローカル checkpoint を確定する。その次の通常の commit-only 更新で 103 番を照合し、適用できることを確認する。
- 余剰版の回収を通知済みのレプリカに、その余剰版を含む新しい snapshot を受信させる。遅延した旧世代の通知と Raft 上の解除を適用しても、現在の FSM 世代で回収が検証・同期されるまで、再起動と leader 交代を挟んだ読み取りが遮断されることを確認する。
- follower が欠落区間を WAL で追えない状態で snapshot を受信させ、旧チェーンの中間エントリを使わず新しい基点から復旧できることを確認する。固定入力試験では snapshot 本体、確定済み payload、未確定末尾の payload・終端、`HardState.Term` または `Vote` を一つずつ変え、候補の照合記録も作り直した場合に、交換・再オープン・再起動で拒否することを試す。
- 定期ローカル snapshot と非同期構成変更の両方で、ファイル配置と各親の同期、準備記録、マーカー同期、確定記録、`Release` の前後で中断する。`.snap` と FSM ファイルと準備記録が別のディレクトリにある場合も含める。定期 snapshot では commit が公開適用位置より先に進んだ状態で、先の位置の checkpoint を認可しないことを確認する。前の実行系や世代の取得結果、固定 view と内容が異なるマーカー、認可前に apply が進んだ取得結果も拒否することを試す。非同期構成変更では公開済み適用位置が `S - 1` のまま `S` のチェックポイントを確定でき、確定後に構成と適用位置を公開することを確認する。WAL のセグメント境界をまたぐ場合と、基点切り替え直後の通常 WAL 更新を途中で止めた場合も試し、redo 後もマーカーが残ることを確認する。
- 構成エントリだけのバッチと、通常データの途中に構成エントリを含むバッチを試す。フェンス取得前でも構成エントリは通常 apply で公開されず、構成変更ハンドラーが順に処理することを確認する。
- 通常の WAL 更新では、`[101:a]` から `[101:b, 102:c]` への未確定末尾の置換を、101 番の書き込み後、102 番のレコード途中、`HardState` 書き込み後、WAL 同期後、確定記録の同期前に止める。更新がセグメントをまたぐ場合と、復旧候補の同期中・交換前後で再中断する場合も含める。準備記録から正しいログと票を再現し、同じ更新が二重に適用されず、確定の同期が終わるまで受信しないことを確認する。前回の同期境界を改変した場合は公開を止めることも試す。
- 準備記録の破損・切り詰め、redo 内容と期待値の同時差し替え、旧更新番号・別レプリカの署名済み記録、鍵が参照できない場合を試し、認証または照合前に redo と受信を始めないことを確認する。
- 旧 WAL の初回導入、空の learner、受信 snapshot による世代切り替えの各経路で、認証済み起点の記録前後に中断する。空の learner では直後に `Commit=0` の heartbeat で term だけを進め、初回更新が記録済みの起点を参照することを確認する。導入済みの起点を失った場合に、現在の WAL から起点を作り直して公開しないことを試す。
- `Ready.Entries` が空で commit だけが進む場合は、同期・再読した既存 WAL の末尾から適用待ちの列を作る。同じ index・term・型で payload を変えた通知、同じ更新の二度目の通知、退役した実行系の完了通知を渡しても適用待ちの列が変わらないことを確認する。
- learner の参加記録、空 FSM、初期 WAL の作成途中、および初回 snapshot 待ちで再起動する。同じ参加世代だけが待機に戻れること、同じ ID の削除・再追加で旧世代 snapshot を enqueue 前に拒否すること、`N >= max(A, J)` の snapshot と WAL の世代確定から初回同期済みへ進むことを確認する。トランスポート ACK と復旧完了通知は別々に検証する。
- leader の WAL から通常の append が可能な learner でも、複製された要求から初回 snapshot の送信を始めることを確認する。同一 term・同じ snapshot index の再試行、および同じ ID の再追加の後に、古い成功・失敗を届けても現在の `Progress` と再試行時刻が変わらないことを試す。
- 同じ term で learner ID を削除・再追加し、旧参加世代の成功 `MsgAppResp` を受信キューに残してから取り出す。native `Step` に渡らず、新世代の `Match` と snapshot 待ちが維持されることを確認する。空の learner が正の commit を持つ heartbeat を拒否し、耐久化した snapshot の応答で初めて `Match` が進むことを試す。
- 送信前、送信中、トランスポート ACK 後、完了通知の受信後、完了提案後の各段階で leader を交代させ、未完了要求の再試行と正当な完了提案の確定を確認する。復元後に通知を落とした場合は要求が残り、新 leader が再送された通知を検証してから完了することを試す。送信元、参加世代、snapshot 位置、または復元世代が異なる通知では、現行の要求が完了しないことも確認する。
- 新 leader が同じ参加世代へ送信中に、前の耐久化済み復元の通知を再送させ、送信結果より先に完了を確定する。同じ完了の再適用で状態が変わらず、現行試行の遅延した成功・失敗はいずれも受理され、`StateSnapshot` に取り残されないことを確認する。
- 暗号化された移行・異形式復元で、複数グループの並行消費、通常 writer の再起動、鍵のローテーションと台帳喪失を試す。保護付きグループでは再暗号化後の署名、証跡付属ファイルを書いた前後の物理 digest の一致、署名と交換の前後の中断、証跡の欠落・不整合を試す。
- 中断済み restore、旧イメージの誤起動、PVC の容量枯渇、GC の再開、旧エクスポートカーソルと再走査の重複排除を検証する。
- ログとメトリクスに、グループ、変換元・先形式、移行フェーズ、行数・バイト数、所要時間、失敗理由を出す。再開できるか判断できるよう、現在の正規形式と最後に照合した applied index を保持する。
- 実際の TTL・fence・履歴を含む匿名化 PVC 複製で、移行時間とピーク追加容量、point read と短い range の p95/p99、古い版の多い範囲走査、同期書き込み、再開後の GC を計測する。クラスタ導入前に Raft と各アダプターの統合テストおよび Jepsen を実行する。

試作は build tag を付けたテスト内で、別 DB へのコピー、再オープン照合、選択マーカーの同期・原子的な公開までを実行する。正規パスを交換する本番起動経路には接続していない。暗号化値や試作で扱わない制御メタデータを検出すると、移行先を公開せず終了する。 [比較とコーデック](../../store/mvcc_memcomparable_prototype_test.go) [起動時移行の試作](../../store/mvcc_memcomparable_migration_prototype_test.go)
