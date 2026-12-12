package avro

// NormalizeMetadata returns a non-nil metadata map for Avro serialization:
// hamba/avro expects a non-nil map[string]string for a map schema.
func NormalizeMetadata(metadata map[string]string) map[string]string {
	if metadata == nil {
		return map[string]string{}
	}
	return metadata
}

// MetadataFromValue restores a metadata map from its decoded representation,
// tolerating both map[string]string and map[string]any (hamba/avro may decode a
// map schema into either, depending on the target type).
func MetadataFromValue(v any) map[string]string {
	out := map[string]string{}
	switch m := v.(type) {
	case map[string]string:
		for k, val := range m {
			out[k] = val
		}
	case map[string]any:
		for k, val := range m {
			if s, ok := val.(string); ok {
				out[k] = s
			}
		}
	}
	return out
}
