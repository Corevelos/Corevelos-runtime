package controller

import (
 "context"
 "net/http"
 "net/http/httptest"
 "testing"
 "time"

 "github.com/tencentcloud/CubeSandbox/Cubelet/internal/tomlext"
 "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/cubelet"
 "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/masterclient"
)

func TestCorevelosNodeStatusTimeout(t *testing.T) {
 cfg := cubelet.DefaultCubeletConfig()
 cfg.NodeStatusUpdateFrequency = tomlext.FromStdTime(time.Second)
 if got := nodeStatusClientTimeout(cfg); got != 10*time.Second { t.Fatalf("timeout=%s", got) }
 cfg.NodeStatusRequestTimeout = tomlext.FromStdTime(3*time.Second)
 if got := nodeStatusClientTimeout(cfg); got != 3*time.Second { t.Fatalf("configured timeout=%s", got) }
 cfg.NodeStatusRequestTimeout = 0
 if got := nodeStatusClientTimeout(cfg); got != 10*time.Second { t.Fatalf("fallback timeout=%s", got) }
 server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  time.Sleep(1200*time.Millisecond)
  w.Header().Set("Content-Type", "application/json")
  _, _ = w.Write([]byte(`{"ret":{"ret_code":200,"ret_msg":"ok"}}`))
 }))
 defer server.Close()
 client := masterclient.New(server.URL, nodeStatusClientTimeout(cfg))
 if err := client.Readyz(context.Background()); err != nil { t.Fatalf("report canceled at report interval: %v", err) }
 // Requests still have a finite timeout and propagate cancellation.
 ctx,cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
 defer cancel()
 if err := client.Readyz(ctx); err == nil { t.Fatal("cancellation was ignored") }
}
