// Package emulatorhost composes the protected runtime for one explicitly owned local emulator.
// emulatorhost 包为一个显式管理的本地模拟器组装受保护运行时。
package emulatorhost

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"time"
)

const (
	maxConfigBytes        = 160 * 1024
	servingGateway        = "gateway-v1"
	servingLeasedWriter   = "leased-writer-v1"
	servingDueWriter      = "owned-due-writer-v1"
	servingSnapshotWriter = "owned-snapshot-writer-v1"
	ownedSharedPosition   = "owned-native-v1"
)

var errConfig = errors.New("invalid protected emulator configuration")

// config receives explicit local startup inputs. No values are reported back to the user.
// config 接收显式的本地启动输入，不向用户回显参数值。
type config struct {
	EmulatorDirectory, Listen                     string
	Tenant, World, Channel                        string
	AuthorityTable, DirectoryTable, MessagesTable string
	Pool, ClientID, Scope                         string
	StreamARN, Shard, WorldRole                   string
	SnapshotFrom, SnapshotPositionSync            string
	WorldReplyEnabled                             bool
	Certificate, PrivateKey                       string
	BrokerEndpoint, BrokerCA, BrokerNamespace     string
	BrokerUsername, BrokerPassword                string
	Private                                       *privateConfig
	Group                                         *groupTestConfig
	Events                                        *timedEventsConfig
	Reports                                       *worldReportConfig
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
		"stream_arn": &c.StreamARN, "shard": &c.Shard, "world_role": &c.WorldRole, "snapshot_from": &c.SnapshotFrom,
		"snapshot_position_sync": &c.SnapshotPositionSync,
		"certificate_pem":        &c.Certificate, "private_key_pem": &c.PrivateKey,
		"broker_endpoint": &c.BrokerEndpoint, "broker_ca_pem": &c.BrokerCA, "broker_namespace": &c.BrokerNamespace,
		"broker_username": &c.BrokerUsername, "broker_password": &c.BrokerPassword,
	}
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return empty, errConfig
	}
	seenReplies := false
	for d.More() {
		name, err := d.Token()
		key, isString := name.(string)
		if err == nil && isString && key == "world_reply_enabled" {
			var raw json.RawMessage
			if seenReplies || d.Decode(&raw) != nil || (string(raw) != "true" && string(raw) != "false") {
				return empty, errConfig
			}
			seenReplies, c.WorldReplyEnabled = true, string(raw) == "true"
			continue
		}
		if err == nil && isString && (key == "private_test" || key == "private_inbox") {
			if c.Private != nil {
				return empty, errConfig
			}
			var raw json.RawMessage
			var private privateConfig
			if d.Decode(&raw) != nil || jsonv2.Unmarshal(raw, &private, jsonv2.RejectUnknownMembers(true)) != nil || !private.complete() {
				return empty, errConfig
			}
			if (key == "private_inbox") != (private.Mode == privateProductInbox) {
				return empty, errConfig
			}
			if private.Mode != privateFixedPairs {
				var members map[string]json.RawMessage
				if jsonv2.Unmarshal(raw, &members) != nil || members["first"] != nil || members["second"] != nil {
					return empty, errConfig
				}
			}
			c.Private = &private
			continue
		}
		if err == nil && isString && key == "group_test" {
			if c.Group != nil {
				return empty, errConfig
			}
			var raw json.RawMessage
			var group groupTestConfig
			if d.Decode(&raw) != nil || jsonv2.Unmarshal(raw, &group, jsonv2.RejectUnknownMembers(true)) != nil || !group.complete() {
				return empty, errConfig
			}
			c.Group = &group
			continue
		}
		if err == nil && isString && key == "timed_events" {
			if c.Events != nil {
				return empty, errConfig
			}
			var raw json.RawMessage
			var events timedEventsConfig
			if d.Decode(&raw) != nil || jsonv2.Unmarshal(raw, &events, jsonv2.RejectUnknownMembers(true)) != nil || !events.complete() {
				return empty, errConfig
			}
			c.Events = &events
			continue
		}
		if err == nil && isString && key == "world_reports" {
			if c.Reports != nil {
				return empty, errConfig
			}
			var raw json.RawMessage
			var reports worldReportConfig
			if d.Decode(&raw) != nil || jsonv2.Unmarshal(raw, &reports, jsonv2.RejectUnknownMembers(true)) != nil || !reports.complete() {
				return empty, errConfig
			}
			c.Reports = &reports
			continue
		}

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
	if err != nil || close != json.Delim('}') {
		return empty, errConfig
	}
	if _, absent := fields["snapshot_position_sync"]; absent {
		delete(fields, "snapshot_position_sync")
	} else if c.WorldRole != servingSnapshotWriter || c.SnapshotPositionSync != ownedSharedPosition {
		return empty, errConfig
	}
	if c.WorldRole != servingSnapshotWriter {
		if c.SnapshotFrom != "" || seenReplies {
			return empty, errConfig
		}
		delete(fields, "snapshot_from")
	}
	switch c.WorldRole {
	case "":
		delete(fields, "world_role")
	case servingLeasedWriter:
		if c.StreamARN == "" || c.Shard == "" || c.MessagesTable == "" || c.Group != nil || c.Private != nil {
			return empty, errConfig
		}
	case servingDueWriter, servingSnapshotWriter:
		if c.WorldRole == servingSnapshotWriter {
			from, err := time.Parse(time.RFC3339Nano, c.SnapshotFrom)
			if err != nil || from.IsZero() || c.SnapshotFrom != from.UTC().Format(time.RFC3339Nano) {
				return empty, errConfig
			}
		}
		if c.StreamARN != "" || c.Shard != "" || c.MessagesTable == "" || c.Group != nil || c.Private != nil {
			return empty, errConfig
		}
		delete(fields, "stream_arn")
		delete(fields, "shard")
	case servingGateway:
		if c.StreamARN != "" || c.Shard != "" || c.MessagesTable != "" || c.Group != nil || c.Private != nil {
			return empty, errConfig
		}
		delete(fields, "stream_arn")
		delete(fields, "shard")
		delete(fields, "messages_table")
	default:
		return empty, errConfig
	}
	if e := c.Events; e != nil && (c.WorldRole != "" || c.Group != nil || e.AppClient == c.ClientID || e.Scope == c.Scope) {
		return empty, errConfig
	}
	if r := c.Reports; r != nil && (c.WorldRole != servingSnapshotWriter || r.ClientID == c.ClientID || r.Scope == c.Scope) {
		return empty, errConfig
	}

	if len(fields) != 0 {
		return empty, errConfig
	}
	if _, err := d.Token(); err != io.EOF || limited.N <= 0 {
		return empty, errConfig
	}
	return c, nil
}
