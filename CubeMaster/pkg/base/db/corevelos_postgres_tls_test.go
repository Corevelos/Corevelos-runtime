package db_test

import (
 "testing"
 "reflect"
 "context"
 "os"
 "net/url"
 "strings"
 "time"
 "crypto/tls"
 "github.com/jackc/pgx/v5/stdlib"
 "gopkg.in/yaml.v3"
 "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/config"
 "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/db"
 "github.com/tencentcloud/CubeSandbox/pkgs/cubedb/dao"
)

func TestCorevelosPostgresTLSConfig(t *testing.T) {
 var cfg config.DBConfig
 if err:=yaml.Unmarshal([]byte("driver: postgres\nextra:\n  sslmode: verify-full\n  statement_timeout: '30000'\n"),&cfg);err!=nil {t.Fatal(err)}
 mapped,err:=db.ConfigFromDBConfig(&cfg);if err!=nil {t.Fatal(err)}
 if !reflect.DeepEqual(mapped.Extra,map[string]string{"sslmode":"verify-full","statement_timeout":"30000"}) {t.Fatalf("PostgreSQL TLS options lost: %#v",mapped.Extra)}
}

func TestCorevelosPostgresTLSLive(t *testing.T) {
 raw:=os.Getenv("COREVELOS_NATIVE_TEST_DATABASE_URL");if raw=="" {t.Skip("explicit development Neon URL required")}
 u,err:=url.Parse(raw);if err!=nil {t.Fatal("invalid test URL")}
 if !strings.HasSuffix(u.Hostname(),".neon.tech") || u.Path!="/corevelos_cube" {t.Fatal("unexpected test target")}
 pwd,_:=u.User.Password()
 cfg:=&config.DBConfig{Driver:"postgres",Addr:u.Hostname()+":5432",User:u.User.Username(),Pwd:pwd,DBName:"corevelos_cube",ConnTimeout:30,Extra:map[string]string{"sslmode":"verify-full"}}
 mapped,err:=db.ConfigFromDBConfig(cfg);if err!=nil {t.Fatal(err)}
 ctx,cancel:=context.WithTimeout(context.Background(),time.Minute);defer cancel()
 g,err:=dao.Open(ctx,mapped);if err!=nil {t.Fatal("verified TLS connection failed:",err)}
 defer dao.Close()
 wire,err:=dao.SQL().Conn(ctx);if err!=nil {t.Fatal(err)}
 defer wire.Close()
 err=wire.Raw(func(raw any) error {
  driver,ok:=raw.(*stdlib.Conn);if !ok {t.Fatal("unexpected SQL driver")}
  encrypted,ok:=driver.Conn().PgConn().Conn().(*tls.Conn);if !ok {t.Fatal("native socket must use TLS")}
  state:=encrypted.ConnectionState()
  if !state.HandshakeComplete || len(state.VerifiedChains)==0 || state.ServerName!=u.Hostname() {t.Fatal("native TLS certificate and hostname must be verified")}
  t.Log("native TLS handshake and certificate/hostname verification passed")
  return nil
 });if err!=nil {t.Fatal(err)}
 var count int64
 if err:=g.Raw("SELECT count(*) FROM goose_db_version WHERE is_applied").Scan(&count).Error;err!=nil || count!=37 {t.Fatal("native migrations unavailable",err,count)}
}
