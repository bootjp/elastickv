package kv

import (
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
)

// RedisKeyIndexView identifies the leader and storage incarnation on which
// a key index build can establish coverage.
type RedisKeyIndexView struct {
	Index                                    store.RedisKeyIndexView
	group, term, configuration, routeVersion uint64
}

type redisKeyIndexStore interface {
	RedisKeyIndexView() (store.RedisKeyIndexView, bool)
}

func (s *ShardStore) RedisKeyIndexView() (RedisKeyIndexView, bool) {
	group, groupID, version, ok := s.redisKeyIndexOwner()
	if !ok {
		return RedisKeyIndexView{}, false
	}
	indexStore, ok := group.Store.(redisKeyIndexStore)
	if !ok {
		return RedisKeyIndexView{}, false
	}
	status := group.Engine.Status()
	if !redisKeyIndexLeaderReady(status) {
		return RedisKeyIndexView{}, false
	}
	index, ok := indexStore.RedisKeyIndexView()
	return RedisKeyIndexView{index, groupID, status.Term, status.ConfigurationIndex, version}, ok
}

// RedisKeyIndexCanRoute allows initial scans arriving on another replica to
// use the same leader as subsequent pages of an indexed iteration.
func (s *ShardStore) RedisKeyIndexCanRoute() bool {
	group, _, _, ok := s.redisKeyIndexOwner()
	if !ok {
		return false
	}
	indexStore, ok := group.Store.(redisKeyIndexStore)
	if !ok {
		return false
	}
	_, ok = indexStore.RedisKeyIndexView()
	return ok
}

func (s *ShardStore) redisKeyIndexOwner() (*ShardGroup, uint64, uint64, bool) {
	routes, version := s.engine.GetIntersectingRoutesWithVersion(nil, nil)
	if version == 0 || len(routes) != 1 {
		return nil, 0, 0, false
	}
	route := routes[0]
	if !redisKeyIndexFullRoute(route) {
		return nil, 0, 0, false
	}
	group, ok := s.groupForID(route.GroupID)
	if !ok || engineForGroup(group) == nil {
		return nil, 0, 0, false
	}
	return group, route.GroupID, version, true
}

func redisKeyIndexFullRoute(route distribution.Route) bool {
	return route.GroupID != 0 && route.State == distribution.RouteStateActive &&
		len(route.Start) == 0 && len(route.End) == 0 && !route.StagedVisibilityActive && route.MigrationJobID == 0
}

func redisKeyIndexLeaderReady(status raftengine.Status) bool {
	return status.State == raftengine.StateLeader && status.Term != 0 &&
		status.ConfigurationIndex != 0 && status.AppliedIndex >= status.ConfigurationIndex &&
		!status.PendingConfChange && status.LeadTransferee == 0
}
