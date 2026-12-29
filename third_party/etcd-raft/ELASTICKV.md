# Embedded etcd Raft

The module contains the build sources and Apache 2.0 license from `go.etcd.io/raft/v3` v3.7.0. ElasticKV adds `RawNode.RequestLearnerSnapshot` so the Raft owner can start a snapshot for a current learner while its append prefix is still available. The explicit request and ordinary catch-up use the same `Progress` transition and `MsgSnap` emission. ElasticKV retains responsibility for admission, transport, and durable completion.

ElasticKV also skips protobuf size counting for unlimited MemoryStorage.Entries reads. Finite byte limits and the capacity of the returned slice retain their upstream semantics.
