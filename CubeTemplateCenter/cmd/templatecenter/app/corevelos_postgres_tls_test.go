package app

import (
 "testing"
 "context"
 "os"
 "net/url"
 "strings"
 "time"
 "crypto/tls"
 "github.com/jackc/pgx/v5/stdlib"
 "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/config"
 "github.com/tencentcloud/CubeSandbox/pkgs/cubedb/dao"
)

func TestCorevelosTemplateCenterTLSLive(t *testing.T) {
 raw:=os.Getenv("COREVELOS_NATIVE_TEST_DATABASE_URL");if raw=="" {t.Skip("explicit development Neon URL required")}
 u,err:=url.Parse(raw);if err!=nil {t.Fatal("invalid test URL")}
 if !strings.HasSuffix(u.Hostname(),".neon.tech") || u.Path!="/corevelos_cube" {t.Fatal("unexpected test target")}
 pwd,_:=u.User.Password()
 cfg:=&config.Config{InstanceDBConfig:&config.DBConfig{Driver:"postgres",Addr:u.Hostname()+":5432",User:u.User.Username(),Pwd:pwd,DBName:"corevelos_cube",ConnTimeout:30,Extra:map[string]string{"sslmode":"verify-full"}}}
 ctx,cancel:=context.WithTimeout(context.Background(),2*time.Minute);defer cancel()
 if err:=initDatabaseSchema(ctx,cfg);err!=nil {t.Fatal("TemplateCenter database startup failed:",err)}
 defer dao.Close()
 wire,err:=dao.SQL().Conn(ctx);if err!=nil {t.Fatal(err)}
 defer wire.Close()
 err=wire.Raw(func(raw any) error {
  driver,ok:=raw.(*stdlib.Conn);if !ok {t.Fatal("unexpected SQL driver")}
  encrypted,ok:=driver.Conn().PgConn().Conn().(*tls.Conn);if !ok {t.Fatal("TemplateCenter socket must use TLS")}
  state:=encrypted.ConnectionState()
  if !state.HandshakeComplete || len(state.VerifiedChains)==0 || state.ServerName!=u.Hostname() {t.Fatal("TemplateCenter certificate and hostname must be verified")}
  t.Log("TemplateCenter schema startup and verified TLS passed")
  return nil
 });if err!=nil {t.Fatal(err)}
}
