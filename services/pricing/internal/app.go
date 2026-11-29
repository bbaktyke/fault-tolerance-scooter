package internal

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/not-for-prod/clay/server"
	"github.com/not-for-prod/clay/transport"
	"google.golang.org/grpc"

	"pricing/config"
	"pricing/internal/application/usecase"
	"pricing/internal/infrastructure/gateway"
	"pricing/internal/infrastructure/messagebus"
	"pricing/internal/infrastructure/storage"
	"pricing/internal/pkg/closer"
	event_router "pricing/internal/pkg/event-router"
	"pricing/internal/pkg/healthcheck"
	"pricing/internal/pkg/inbox"
	"pricing/internal/pkg/worker"
)

// App application
type App struct {
	gateway      *gateway.Registry
	messageBus   *messagebus.Registry
	inbox        *inbox.Inbox
	inboxWorkers []worker.Worker
	eventRouter  *event_router.EventRouter[string, []byte]

	pool       *pgxpool.Pool
	storage    *storage.Registry
	usecases   *usecase.Registry
	mainServer *server.Server

	adminListener net.Listener
	adminMux      *chi.Mux

	controllers []transport.ServiceDesc

	grpcConn map[string]grpc.ClientConnInterface

	started    int32
	terminated int32

	// tariffsLoaded = 1 только после успешной загрузки непустого справочника.
	tariffsLoaded int32
	// tariffsLoadErr хранит текст последней ошибки загрузки (string).
	tariffsLoadErr atomic.Value

	// cordoned = 1 — ручной запрет участия этого экземпляра в трафике
	// (POST /cordon на admin-сервере), снимается POST /uncordon.
	cordoned int32

	// обработчик health check probe
	healthCheck healthcheck.Handler

	// closers for graceful shutdown
	publicCloser *closer.Closer

	adminCloser *closer.Closer
}

// New конструктор
func New(ctx context.Context) *App {
	app := &App{
		grpcConn:     make(map[string]grpc.ClientConnInterface),
		publicCloser: closer.New(syscall.SIGTERM, syscall.SIGINT),
		adminCloser:  closer.New(),
	}

	// init admin server
	if err := app.initAdminServer(ctx); err != nil {
		log.Fatalf("[APP] Не удалось инициализировать приложение: %s", err.Error())
	}

	// run admin server before init application
	app.runAdminServer(ctx)

	if err := app.init(ctx); err != nil {
		log.Fatalf("[APP] Не удалось инициализировать приложение: %s", err.Error())
	}
	// Файл загружается в фоне: сервер стартует раньше готовности справочника,
	// поэтому readiness ждёт результата загрузки (см. проверку "tariffs").
	go func() {
		if err := app.storage.Tariffs.LoadTariffs(ctx, config.Instance().TariffsFile); err != nil {
			app.tariffsLoadErr.Store(err.Error())
			slog.Error("Не удалось загрузить тарифы", "error", err)
			return
		}
		if !app.storage.Tariffs.IsLoaded() {
			app.tariffsLoadErr.Store("справочник тарифов пуст")
			slog.Error("Не удалось загрузить тарифы", "error", "справочник тарифов пуст")
			return
		}
		atomic.StoreInt32(&app.tariffsLoaded, 1)
		slog.Info("Тарифы загружены")
	}()

	return app
}

// runAdminServer запускает служебный сервер (debug endpoint'ы, healthcheck etc.)
func (a *App) runAdminServer(_ context.Context) {
	adminServer := &http.Server{
		Handler: a.adminMux,
	}

	go func() {
		if err := adminServer.Serve(a.adminListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			a.adminCloser.CloseAll()
		}
	}()

	a.adminCloser.Add(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		adminServer.SetKeepAlivesEnabled(false)
		if err := adminServer.Shutdown(ctx); err != nil {
			return fmt.Errorf("error during shutdown admin http server: %w", err)
		}
		return nil
	})
}

// Run запуск приложения
func (a *App) Run(ctx context.Context) {
	if a.mainServer != nil {
		go func() {
			if err := a.mainServer.Run(a.controllers...); err != nil {
				slog.Error("Ошибка основного сервера", "error", err)
				a.publicCloser.CloseAll()
			}
		}()
	}

	a.messageBus.Run(ctx)
	for _, background := range a.inboxWorkers {
		if err := background.Start(ctx); err != nil {
			slog.ErrorContext(ctx, "Не удалось запустить inbox worker", "error", err)
			a.publicCloser.CloseAll()
		}
	}

	// start signal
	atomic.StoreInt32(&a.started, 1)

	slog.Info("Приложение запущено",
		"service", "pricing",
		"grpc_port", config.Instance().GrpcServer.Port,
		"http_port", config.Instance().HttpServer.Port,
	)

	a.publicCloser.Wait()

	closer.CloseAll()

	a.adminCloser.CloseAll()
}

func (a *App) init(ctx context.Context) error {
	initFuncs := []func(context.Context) error{
		a.initMainServer,
		a.initGrpcConn,
		a.initPostgres,
		a.initStorage,
		a.initGateway,
		a.initInbox,
		a.initMessageBus,
		a.initUsecases,
		a.initHandlers,
		a.initInboxWorkers,
		a.initControllers,
	}

	for _, f := range initFuncs {
		err := f(ctx)
		if err != nil {
			return err
		}
	}
	return nil
}
