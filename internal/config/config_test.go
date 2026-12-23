package config

import (
	"strings"
	"testing"
	"time"
)

const hash = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"

func TestDefaults(t *testing.T) {
	c, err := Parse([]byte(`{"routes":[{"name":"a","prefix":"/a/","upstreams":["http://x:1"],"methods":["get"]}],
		"clients":[{"name":"c","key_sha256":"` + strings.ToUpper(hash) + `","rate":{"per_second":1,"burst":2},"routes":["a"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	r := c.Routes[0]
	if c.Listen != ":8080" || r.Prefix != "/a" || r.Methods[0] != "GET" || time.Duration(r.Timeout) != 30*time.Second || c.Clients[0].KeySHA256 != hash {
		t.Fatalf("%+v", c)
	}
}

func TestReportsEveryMistake(t *testing.T) {
	_, err := Parse([]byte(`{"routes":[
		{"name":"a","prefix":"a","upstreams":["ftp://x"],"retries":9},
		{"name":"a","prefix":"/b","upstreams":[],"public_rate":{"per_second":0,"burst":1}}],
		"clients":[{"name":"c","key_sha256":"abc","rate":{"per_second":1,"burst":0},"routes":["zzz"]}]}`))
	if err == nil {
		t.Fatal("accepted")
	}
	for _, want := range []string{"must start with /", "not an http(s) address", "retries", "used twice", "no upstreams", "per_second above 0", "isn't public", "not a SHA-256", `no route is called "zzz"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in:\n%v", want, err)
		}
	}
}

func TestRejectsUnknownFieldsAndBadDurations(t *testing.T) {
	for _, s := range []string{`{"routs":[]}`, `{"routes":[{"timeout":5}]}`, `{"routes":[{"timeout":"soon"}]}`, `{"routes":[{"timeout":"-1s"}]}`, `{}`} {
		if _, err := Parse([]byte(s)); err == nil {
			t.Errorf("accepted %s", s)
		}
	}
}
