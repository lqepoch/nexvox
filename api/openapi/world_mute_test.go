package openapi_test

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
)

func TestLocalWorldMuteContract(t *testing.T) {
	doc := load(t, localSpec)
	item := at(t, doc, "paths", httpapi.WorldMutePath)
	if len(item) != 2 || len(list(t, item, "parameters")) != 3 {
		t.Fatal("expected one scoped World mute operation with three path parameters")
	}
	op := at(t, item, "post")
	if !reflect.DeepEqual(op["security"], []any{object{"LocalWorldMuteOperator": []any{}}}) {
		t.Fatal("World mute must require only the separate operator credential")
	}
	role := at(t, doc, "components", "securitySchemes", "LocalWorldMuteOperator")
	if role["type"] != "http" || role["scheme"] != "bearer" {
		t.Fatal("operator credential must be a bearer")
	}
	parameters := list(t, op, "parameters")
	if len(parameters) != 1 {
		t.Fatal("World mute requires one command-key declaration")
	}
	header := resolveLocal(t, doc, parameters[0].(object))
	if header["name"] != "Idempotency-Key" || header["in"] != "header" || header["required"] != true {
		t.Fatal("World mute command key must be required")
	}
	request := at(t, op, "requestBody")
	in := resolveLocal(t, doc, at(t, request, "content", "application/json", "schema"))
	if request["required"] != true || in["additionalProperties"] != false ||
		!reflect.DeepEqual(list(t, in, "required"), []any{"targetId", "durationSeconds", "expectedRevision"}) {
		t.Fatal("World mute accepts only a complete, closed request")
	}
	duration := at(t, in, "properties", "durationSeconds")
	if duration["minimum"] != float64(1) || duration["maximum"] != float64(3600) {
		t.Fatal("zero must not be a clear command")
	}
	spec, err := os.ReadFile(localSpec)
	if err != nil {
		t.Fatal(err)
	}
	// Keep unsigned revision limits exact even above the binary64 integer range.
	// 无符号修订号上限即使超出 binary64 的精确整数范围也必须保持精确。
	decoder := json.NewDecoder(strings.NewReader(string(spec)))
	decoder.UseNumber()
	var exact object
	if err := decoder.Decode(&exact); err != nil {
		t.Fatal(err)
	}
	if at(t, exact, "components", "schemas", "WorldMuteChange", "properties", "expectedRevision")["maximum"] != json.Number("18446744073709551614") {
		t.Fatal("World mute must declare the exact unsigned revision limit")
	}
	res := at(t, op, "responses")
	if len(res) != 7 {
		t.Fatal("unexpected World mute response set")
	}
	for _, status := range []string{"400", "401", "403", "404", "409", "503"} {
		_ = resolveLocal(t, doc, at(t, res, status))
	}
	receipt := resolveLocal(t, doc, at(t, res, "200", "content", "application/json", "schema"))
	if receipt["additionalProperties"] != false ||
		!reflect.DeepEqual(list(t, receipt, "required"), []any{"revision", "mutedUntil"}) ||
		at(t, receipt, "properties", "mutedUntil")["format"] != "date-time" {
		t.Fatal("world mute receipt must contain only its revision and UTC expiry")
	}
}

func TestLocalWorldUnmuteContract(t *testing.T) {
	doc := load(t, localSpec)
	item := at(t, doc, "paths", httpapi.WorldUnmutePath)
	if len(item) != 2 || len(list(t, item, "parameters")) != 3 {
		t.Fatal("expected a separate scoped World unmute operation")
	}
	post := at(t, item, "post")
	if !reflect.DeepEqual(post["security"], []any{object{"LocalWorldMuteOperator": []any{}}}) {
		t.Fatal("unmute must use the existing independent World moderator only")
	}
	params := list(t, post, "parameters")
	if len(params) != 1 || params[0].(object)["$ref"] != "#/components/parameters/WorldMuteCommandKey" {
		t.Fatal("unmute must share the mute command key")
	}
	request := at(t, post, "requestBody")
	in := resolveLocal(t, doc, at(t, request, "content", "application/json", "schema"))
	if request["required"] != true || in["additionalProperties"] != false ||
		!reflect.DeepEqual(list(t, in, "required"), []any{"targetId", "expectedRevision"}) ||
		at(t, in, "properties")["durationSeconds"] != nil {
		t.Fatal("unmute must accept only exact target and revision, not duration")
	}
	res := at(t, post, "responses")
	if len(res) != 7 {
		t.Fatal("unexpected World unmute response set")
	}
	for _, status := range []string{"400", "401", "403", "404", "409", "503"} {
		_ = resolveLocal(t, doc, at(t, res, status))
	}
	receipt := resolveLocal(t, doc, at(t, res, "200", "content", "application/json", "schema"))
	if receipt["additionalProperties"] != false ||
		!reflect.DeepEqual(list(t, receipt, "required"), []any{"revision"}) ||
		at(t, receipt, "properties")["mutedUntil"] != nil {
		t.Fatal("the clear receipt must not expose an invented expiry")
	}
}
