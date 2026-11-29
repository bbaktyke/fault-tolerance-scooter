package config

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
)

// grpcMaxAttemptsLimit — grpc-go молча урезает maxAttempts до 5, поэтому
// большее значение в конфиге вводило бы в заблуждение.
const grpcMaxAttemptsLimit = 5

// GrpcClient описывает политику исходящих вызовов к одной зависимости.
// Из неё строится gRPC service config (methodConfig) для grpc.WithDefaultServiceConfig.
type GrpcClient struct {
	// Service — полное имя proto-сервиса, например scooter.scooter.v1.ScooterService.
	Service string `yaml:"service"`
	// Methods — политики по имени метода (GetScooter).
	Methods map[string]GrpcMethod `yaml:"methods"`

	// Retry-бюджет (gRPC retryThrottling). Один счётчик на ClientConn — общий
	// для всех запросов и горутин к этой зависимости в пределах процесса.
	// Ошибка из retryable_status_codes списывает 1 токен (включая последнюю
	// попытку), успешный RPC возвращает ThrottleTokenRatio. Повтор разрешён
	// только пока tokens > ThrottleMaxTokens/2. Первые попытки не ограничиваются.
	ThrottleMaxTokens  float64 `yaml:"throttle_max_tokens"`
	ThrottleTokenRatio float64 `yaml:"throttle_token_ratio"`
}

type GrpcMethod struct {
	// Timeout — общий дедлайн вызова вместе со всеми повторами.
	// Если у входящего контекста дедлайн меньше, действует он.
	Timeout time.Duration `yaml:"timeout"`
	Retry   *GrpcRetry    `yaml:"retry"`
}

type GrpcRetry struct {
	MaxAttempts          int           `yaml:"max_attempts"`
	InitialBackoff       time.Duration `yaml:"initial_backoff"`
	MaxBackoff           time.Duration `yaml:"max_backoff"`
	BackoffMultiplier    float64       `yaml:"backoff_multiplier"`
	RetryableStatusCodes []string      `yaml:"retryable_status_codes"`
}

func (c GrpcClient) Validate(name string) error {
	if c.Service == "" {
		return fmt.Errorf("grpc_client.%s.service must be set", name)
	}
	if len(c.Methods) == 0 {
		return fmt.Errorf("grpc_client.%s.methods must not be empty", name)
	}
	if (c.ThrottleMaxTokens == 0) != (c.ThrottleTokenRatio == 0) {
		return fmt.Errorf("grpc_client.%s: throttle_max_tokens and throttle_token_ratio must be set together", name)
	}
	if c.ThrottleMaxTokens != 0 {
		// Ограничения из спецификации gRPC A6; вне них NewClient отвергнет конфиг.
		if c.ThrottleMaxTokens <= 0 || c.ThrottleMaxTokens > 1000 {
			return fmt.Errorf("grpc_client.%s.throttle_max_tokens must be in (0, 1000]", name)
		}
		if c.ThrottleTokenRatio <= 0 || c.ThrottleTokenRatio > 1 {
			return fmt.Errorf("grpc_client.%s.throttle_token_ratio must be in (0, 1]", name)
		}
	}
	for method, policy := range c.Methods {
		path := fmt.Sprintf("grpc_client.%s.methods.%s", name, method)
		if method == "" {
			return fmt.Errorf("grpc_client.%s: method name must not be empty", name)
		}
		if policy.Timeout < 0 {
			return fmt.Errorf("%s.timeout must not be negative", path)
		}
		if r := policy.Retry; r != nil {
			if r.MaxAttempts < 2 || r.MaxAttempts > grpcMaxAttemptsLimit {
				return fmt.Errorf("%s.retry.max_attempts must be between 2 and %d", path, grpcMaxAttemptsLimit)
			}
			if r.InitialBackoff <= 0 || r.MaxBackoff <= 0 {
				return fmt.Errorf("%s.retry backoffs must be positive", path)
			}
			if r.MaxBackoff < r.InitialBackoff {
				return fmt.Errorf("%s.retry.max_backoff must not be less than initial_backoff", path)
			}
			if r.BackoffMultiplier <= 0 {
				return fmt.Errorf("%s.retry.backoff_multiplier must be positive", path)
			}
			if len(r.RetryableStatusCodes) == 0 {
				return fmt.Errorf("%s.retry.retryable_status_codes must not be empty", path)
			}
			for _, code := range r.RetryableStatusCodes {
				var c codes.Code
				if err := c.UnmarshalJSON([]byte(strconv.Quote(code))); err != nil {
					return fmt.Errorf("%s.retry: unknown status code %q", path, code)
				}
			}
		}
	}
	return nil
}

// ServiceConfigJSON строит gRPC service config в формате
// https://github.com/grpc/grpc/blob/master/doc/service_config.md.
func (c GrpcClient) ServiceConfigJSON() (string, error) {
	type name struct {
		Service string `json:"service"`
		Method  string `json:"method"`
	}
	type retryPolicy struct {
		MaxAttempts          int      `json:"maxAttempts"`
		InitialBackoff       string   `json:"initialBackoff"`
		MaxBackoff           string   `json:"maxBackoff"`
		BackoffMultiplier    float64  `json:"backoffMultiplier"`
		RetryableStatusCodes []string `json:"retryableStatusCodes"`
	}
	type methodConfig struct {
		Name        []name       `json:"name"`
		Timeout     string       `json:"timeout,omitempty"`
		RetryPolicy *retryPolicy `json:"retryPolicy,omitempty"`
	}

	type retryThrottling struct {
		MaxTokens  float64 `json:"maxTokens"`
		TokenRatio float64 `json:"tokenRatio"`
	}

	var sc struct {
		MethodConfig    []methodConfig   `json:"methodConfig"`
		RetryThrottling *retryThrottling `json:"retryThrottling,omitempty"`
	}
	if c.ThrottleMaxTokens > 0 {
		sc.RetryThrottling = &retryThrottling{MaxTokens: c.ThrottleMaxTokens, TokenRatio: c.ThrottleTokenRatio}
	}
	for method, policy := range c.Methods {
		mc := methodConfig{Name: []name{{Service: c.Service, Method: method}}}
		if policy.Timeout > 0 {
			mc.Timeout = protoDuration(policy.Timeout)
		}
		if r := policy.Retry; r != nil {
			mc.RetryPolicy = &retryPolicy{
				MaxAttempts:          r.MaxAttempts,
				InitialBackoff:       protoDuration(r.InitialBackoff),
				MaxBackoff:           protoDuration(r.MaxBackoff),
				BackoffMultiplier:    r.BackoffMultiplier,
				RetryableStatusCodes: r.RetryableStatusCodes,
			}
		}
		sc.MethodConfig = append(sc.MethodConfig, mc)
	}

	raw, err := json.Marshal(sc)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// protoDuration форматирует длительность как google.protobuf.Duration в JSON: "0.01s".
func protoDuration(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + "s"
}
