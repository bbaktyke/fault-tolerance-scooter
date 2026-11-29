package internal

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"api-gateway/config"
	external "api-gateway/internal/pkg/pb/external/scooter/scooter/v1"
)

type flakyScooter struct {
	external.UnimplementedScooterServiceServer
	failures int32 // сколько первых вызовов вернуть с ошибкой
	code     codes.Code
	calls    atomic.Int32
}

func (s *flakyScooter) GetScooter(_ context.Context, r *external.GetScooterRequest) (*external.GetScooterResponse, error) {
	if s.calls.Add(1) <= s.failures {
		return nil, status.Error(s.code, "injected")
	}
	return &external.GetScooterResponse{Scooter: &external.Scooter{Id: r.GetScooterId()}}, nil
}

func dialFlaky(t *testing.T, srv *flakyScooter) external.ScooterServiceClient {
	t.Helper()
	t.Setenv("CONFIG_PATH", "../config/config.yaml")
	cfg, err := config.Read()
	if err != nil {
		t.Fatal(err)
	}
	sc, err := cfg.GrpcClients[config.ScooterService].ServiceConfigJSON()
	if err != nil {
		t.Fatal(err)
	}

	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	external.RegisterScooterServiceServer(server, srv)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(sc),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return external.NewScooterServiceClient(conn)
}

func TestGetScooterRetriesUnavailable(t *testing.T) {
	srv := &flakyScooter{failures: 3, code: codes.Unavailable}
	client := dialFlaky(t, srv)

	resp, err := client.GetScooter(context.Background(), &external.GetScooterRequest{ScooterId: "id"})
	if err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}
	if resp.GetScooter().GetId() != "id" || srv.calls.Load() != 4 {
		t.Fatalf("calls=%d resp=%v", srv.calls.Load(), resp)
	}
}

func TestGetScooterStopsAfterMaxAttempts(t *testing.T) {
	srv := &flakyScooter{failures: 100, code: codes.Unavailable}
	client := dialFlaky(t, srv)

	start := time.Now()
	_, err := client.GetScooter(context.Background(), &external.GetScooterRequest{ScooterId: "id"})
	if status.Code(err) != codes.Unavailable || srv.calls.Load() != 4 {
		t.Fatalf("code=%v calls=%d", status.Code(err), srv.calls.Load())
	}
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("retries took %v, over 300ms budget", elapsed)
	}
}

func TestGetScooterDoesNotRetryOtherCodes(t *testing.T) {
	srv := &flakyScooter{failures: 100, code: codes.NotFound}
	client := dialFlaky(t, srv)

	_, err := client.GetScooter(context.Background(), &external.GetScooterRequest{ScooterId: "id"})
	if status.Code(err) != codes.NotFound || srv.calls.Load() != 1 {
		t.Fatalf("code=%v calls=%d", status.Code(err), srv.calls.Load())
	}
}

// Задание 2: при 100% отказе бюджет ограничивает повторы всего потока,
// а не одного запроса. Без бюджета было бы 600 * max_attempts попыток.
func TestGetScooterRetryBudgetLimitsWholeFlow(t *testing.T) {
	const requests = 600
	srv := &flakyScooter{failures: 1 << 30, code: codes.Unavailable}
	client := dialFlaky(t, srv)

	cfg, err := config.Read()
	if err != nil {
		t.Fatal(err)
	}
	maxTokens := int(cfg.GrpcClients[config.ScooterService].ThrottleMaxTokens)
	budget := maxTokens/2 - 1 // B

	run := func() int32 {
		before := srv.calls.Load()
		var wg sync.WaitGroup
		for range requests {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = client.GetScooter(context.Background(), &external.GetScooterRequest{ScooterId: "id"})
			}()
		}
		wg.Wait()
		return srv.calls.Load() - before
	}

	first := run()
	if retries := int(first) - requests; retries < 1 || retries > budget {
		t.Fatalf("first run: attempts=%d, retries=%d, want 1..%d", first, retries, budget)
	}
	t.Logf("первый прогон: %d попыток, %d повторов (B=%d)", first, int(first)-requests, budget)

	// Без успехов токены не возвращаются — повторов больше нет.
	if second := run(); second != requests {
		t.Fatalf("second run with empty budget: attempts=%d, want %d", second, requests)
	}
}
