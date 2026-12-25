package raftadmin

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	defaultHealthPollInterval = 250 * time.Millisecond
	minHealthPollInterval     = 10 * time.Millisecond
	healthPollIntervalEnv     = "RAFTADMIN_HEALTH_POLL_INTERVAL_MS"
)

type stateReader interface {
	State() raftengine.State
}

func observeStaticServingHealth(ctx context.Context, healthSrv *health.Server, serviceNames []string) {
	services := dedupeNamedServices(serviceNames)
	if len(services) == 0 {
		return
	}
	setHealthStatus(healthSrv, services, healthpb.HealthCheckResponse_SERVING)
	<-ctx.Done()
	setHealthStatus(healthSrv, services, healthpb.HealthCheckResponse_NOT_SERVING)
}

func observeLeaderHealth(ctx context.Context, engine stateReader, healthSrv *health.Server, serviceNames []string, pollInterval time.Duration) {
	services := append([]string{""}, dedupeNamedServices(serviceNames)...)
	status := currentHealthStatus(ctx, engine)
	setHealthStatus(healthSrv, services, status)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			setHealthStatus(healthSrv, services, healthpb.HealthCheckResponse_NOT_SERVING)
			return
		case <-ticker.C:
			next := currentHealthStatus(ctx, engine)
			if next != status {
				setHealthStatus(healthSrv, services, next)
				status = next
			}
		}
	}
}

func healthPollInterval() time.Duration {
	raw := strings.TrimSpace(os.Getenv(healthPollIntervalEnv))
	if raw == "" {
		return defaultHealthPollInterval
	}
	millis, err := strconv.Atoi(raw)
	if err != nil || millis <= 0 {
		return defaultHealthPollInterval
	}
	interval := time.Duration(millis) * time.Millisecond
	if interval < minHealthPollInterval {
		return minHealthPollInterval
	}
	return interval
}

func currentHealthStatus(parent context.Context, engine stateReader) healthpb.HealthCheckResponse_ServingStatus {
	if engine == nil {
		return healthpb.HealthCheckResponse_NOT_SERVING
	}
	checker, ok := engine.(raftengine.HealthReader)
	if !ok {
		return servingStatusForState(engine.State())
	}

	if err := checker.CheckServing(parent); err != nil {
		return healthpb.HealthCheckResponse_NOT_SERVING
	}
	return healthpb.HealthCheckResponse_SERVING
}

func servingStatusForState(state raftengine.State) healthpb.HealthCheckResponse_ServingStatus {
	if state == raftengine.StateLeader {
		return healthpb.HealthCheckResponse_SERVING
	}
	return healthpb.HealthCheckResponse_NOT_SERVING
}

func dedupeNamedServices(serviceNames []string) []string {
	seen := map[string]struct{}{}
	services := make([]string, 0, len(serviceNames))
	for _, name := range serviceNames {
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		services = append(services, name)
	}
	return services
}

func setHealthStatus(healthSrv *health.Server, services []string, status healthpb.HealthCheckResponse_ServingStatus) {
	if healthSrv == nil {
		return
	}
	for _, service := range services {
		healthSrv.SetServingStatus(service, status)
	}
}
