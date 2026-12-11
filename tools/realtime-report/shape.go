package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
)

// checkShape requires each field once, including zero-valued counters. Go's
// default struct decoder accepts absent and duplicate members.
// checkShape 要求每个字段恰好出现一次，包括值为零的计数器；默认解码器允许缺失和重复。
func checkShape(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := verifyObject(decoder, fieldsFor(reflect.TypeFor[report]())); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("report contains trailing input")
	}
	return nil
}

func fieldsFor(t reflect.Type) map[string]reflect.Type {
	fields := make(map[string]reflect.Type, t.NumField())
	for i := range t.NumField() {
		field := t.Field(i)
		if field.Anonymous {
			for name, typ := range fieldsFor(field.Type) {
				fields[name] = typ
			}
			continue
		}
		fields[field.Tag.Get("json")] = field.Type
	}
	return fields
}

func verifyObject(d *json.Decoder, known map[string]reflect.Type) error {
	open, err := d.Token()
	if err != nil || open != json.Delim('{') {
		return errors.New("report member must be an object")
	}
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return errors.New("invalid report field name")
		}
		name, ok := token.(string)
		typ, wanted := known[name]
		if !ok || !wanted {
			return errors.New("unknown or duplicate report field")
		}
		delete(known, name)
		if typ.Kind() == reflect.Struct {
			if err := verifyObject(d, fieldsFor(typ)); err != nil {
				return err
			}
			continue
		}
		value, err := d.Token()
		if err != nil {
			return errors.New("invalid report field value")
		}
		if typ.Kind() == reflect.String {
			if _, ok := value.(string); !ok {
				return errors.New("report metadata field must be a string")
			}
		} else if _, ok := value.(json.Number); !ok {
			return errors.New("report measurement field must be a number")
		}
	}
	close, err := d.Token()
	if err != nil || close != json.Delim('}') || len(known) != 0 {
		return errors.New("report is missing explicit required fields")
	}
	return nil
}
