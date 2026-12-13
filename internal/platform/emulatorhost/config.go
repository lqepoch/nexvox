// Package emulatorhost composes the protected runtime for one explicitly owned local emulator.
// emulatorhost 包为一个显式管理的本地模拟器组装受保护运行时。
package emulatorhost

import (
	"encoding/json"
	"errors"
	"io"
)

const maxConfigBytes = 160 * 1024

var errConfig = errors.New("invalid protected emulator configuration")

// config receives explicit local startup inputs. No values are reported back to the user.
// config 接收显式的本地启动输入，不向用户回显参数值。
type config struct {
	EmulatorDirectory, Listen                     string
	Tenant, World, Channel                        string
	AuthorityTable, DirectoryTable, MessagesTable string
	Pool, ClientID, Scope                         string
	StreamARN, Shard                              string
	Certificate, PrivateKey                       string
	BrokerEndpoint, BrokerCA, BrokerNamespace     string
	BrokerUsername, BrokerPassword                string
}

func readConfig(input io.Reader) (config, error) {
	var empty, c config
	if input == nil {
		return empty, errConfig
	}
	limited := &io.LimitedReader{R: input, N: maxConfigBytes + 1}
	d := json.NewDecoder(limited)
	fields := map[string]*string{
		"emulator_directory": &c.EmulatorDirectory, "listen": &c.Listen,
		"tenant": &c.Tenant, "world": &c.World, "channel": &c.Channel,
		"authority_table": &c.AuthorityTable, "directory_table": &c.DirectoryTable, "messages_table": &c.MessagesTable,
		"pool": &c.Pool, "client_id": &c.ClientID, "scope": &c.Scope,
		"stream_arn": &c.StreamARN, "shard": &c.Shard, "certificate_pem": &c.Certificate, "private_key_pem": &c.PrivateKey,
		"broker_endpoint": &c.BrokerEndpoint, "broker_ca_pem": &c.BrokerCA, "broker_namespace": &c.BrokerNamespace,
		"broker_username": &c.BrokerUsername, "broker_password": &c.BrokerPassword,
	}
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return empty, errConfig
	}
	for d.More() {
		name, err := d.Token()
		key, isString := name.(string)
		dst := fields[key]
		if err != nil || !isString || dst == nil {
			return empty, errConfig
		}
		if err := d.Decode(dst); err != nil || *dst == "" {
			return empty, errConfig
		}
		delete(fields, key)
	}
	close, err := d.Token()
	if err != nil || close != json.Delim('}') || len(fields) != 0 {
		return empty, errConfig
	}
	if _, err := d.Token(); err != io.EOF || limited.N <= 0 {
		return empty, errConfig
	}
	return c, nil
}
