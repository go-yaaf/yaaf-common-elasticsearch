package elasticsearch

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"

	"github.com/elastic/go-elasticsearch/v9/typedapi/types"
	"github.com/go-yaaf/yaaf-common/entity"
)

// elasticWrappedError preserves the human-readable reason string from an
// Elasticsearch error while keeping the original error accessible via errors.As / errors.Is.
type elasticWrappedError struct {
	msg string
	err error
}

func (e *elasticWrappedError) Error() string { return e.msg }
func (e *elasticWrappedError) Unwrap() error { return e.err }

// Create index template for specific entity
func (dbs *ElasticStore) createEntityIndexTemplate(factory entity.EntityFactory) (string, error) {
	if factory == nil {
		return "", errors.New("entity factory is nil")
	}
	ent := factory()
	if ent == nil {
		return "", errors.New("entity factory returned nil")
	}

	rType := reflect.TypeOf(ent)
	for rType != nil && rType.Kind() == reflect.Ptr {
		rType = rType.Elem()
	}
	if rType == nil || rType.Kind() != reflect.Struct {
		return "", errors.New("entity must be a struct or pointer to struct")
	}

	properties := entity.Json{}
	dbs.addStructMapping(rType, properties)

	mappings := entity.Json{"properties": properties}
	template := entity.Json{"mappings": mappings}

	idxPattern := ent.TABLE()
	if idx := strings.Index(idxPattern, "-"); idx >= 0 {
		idxPattern = idxPattern[:idx] + "-*"
	}
	indexTmpl := entity.Json{
		"index_patterns": []string{idxPattern},
		"template":       template,
	}

	// Convert template to string
	data, err := json.Marshal(indexTmpl)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// map struct fields
func (dbs *ElasticStore) addStructMapping(fType reflect.Type, props entity.Json) {
	for fType != nil && fType.Kind() == reflect.Ptr {
		fType = fType.Elem()
	}
	if fType == nil || fType.Kind() != reflect.Struct {
		return
	}
	numFields := fType.NumField()
	for i := 0; i < numFields; i++ {
		sf := fType.Field(i)
		dbs.addFieldMapping(sf, props)
	}
}

// Add struct field mapping
func (dbs *ElasticStore) addFieldMapping(sf reflect.StructField, props entity.Json) {
	// If this is an embedded struct (or pointer to struct), map its fields.
	if sf.Anonymous {
		dbs.addStructMapping(sf.Type, props)
		return
	}
	if !sf.IsExported() || len(sf.Name) == 0 {
		return
	}

	name := strings.ToLower(sf.Name[:1]) + sf.Name[1:]
	spec := entity.Json{}

	// Special case: Timestamp
	if sf.Type.String() == "entity.Timestamp" {
		spec["type"] = "date"
		spec["format"] = "epoch_millis"
		props[name] = spec
		return
	}

	switch sf.Type.Kind() {
	case reflect.String:
		spec["type"] = "keyword"
	case reflect.Int, reflect.Int64, reflect.Uint, reflect.Uint64:
		spec["type"] = "long"
	case reflect.Int8, reflect.Uint8:
		spec["type"] = "short"
	case reflect.Int16, reflect.Int32, reflect.Uint16, reflect.Uint32:
		spec["type"] = "integer"
	case reflect.Float32, reflect.Float64:
		spec["type"] = "double"
	case reflect.Bool:
		spec["type"] = "boolean"
	default:
		return
	}
	props[name] = spec
}

// ElasticError wraps errors returned by Elasticsearch to provide a more meaningful message
// while preserving the underlying error chain for errors.Is / errors.As.
func ElasticError(err error) error {
	if err == nil {
		return nil
	}

	var ee *types.ElasticsearchError
	if errors.As(err, &ee) {
		if len(ee.ErrorCause.RootCause) > 0 {
			if rc := ee.ErrorCause.RootCause[0]; rc.Reason != nil {
				return &elasticWrappedError{msg: *rc.Reason, err: err}
			}
			return ee
		}
		if ee.ErrorCause.Reason != nil {
			return &elasticWrappedError{msg: *ee.ErrorCause.Reason, err: err}
		}
		return ee
	}
	return err
}
