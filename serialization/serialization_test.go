package serialization

import (
	"bytes"
	"testing"
)

func TestSchemaVersionCompare(t *testing.T) {
	if SchemaVersion("1").Compare(SchemaVersion("2")) != -1 {
		t.Fatal("1 < 2 must be -1")
	}
	if SchemaVersion("2").Compare(SchemaVersion("1")) != 1 {
		t.Fatal("2 > 1 must be 1")
	}
	if SchemaVersion("1").Compare(SchemaVersion("1")) != 0 {
		t.Fatal("1 == 1 must be 0")
	}
}

func TestSerializedDataSchemaKey(t *testing.T) {
	d := SerializedData{
		Encoding:      JSON,
		Provider:      JACKSON,
		SchemaType:    "order",
		SchemaVersion: "1",
	}
	key := d.SchemaKey()
	if key.Encoding != JSON || key.Provider != JACKSON || key.SchemaType != "order" || key.SchemaVersion != "1" {
		t.Fatalf("SchemaKey() = %+v", key)
	}
}

func TestSerializedDataEqual(t *testing.T) {
	base := func() SerializedData {
		return SerializedData{
			Data:          []byte("payload"),
			Encoding:      JSON,
			Provider:      JACKSON,
			SchemaVersion: "1",
		}
	}

	if !base().Equal(base()) {
		t.Fatal("identical data must be Equal")
	}

	other := base()
	other.Data = []byte("different")
	if base().Equal(other) {
		t.Fatal("different bytes must not be Equal")
	}

	nilData := base()
	nilData.Data = nil
	emptyData := base()
	emptyData.Data = []byte{}
	if !nilData.Equal(emptyData) {
		t.Fatal("nil and empty Data must be Equal")
	}
}

func TestSerializedDataAddRemoveTransferEncoding(t *testing.T) {
	d := SerializedData{Data: []byte("abc")}

	// base64-like transform
	encode := func(b []byte) ([]byte, error) { return append([]byte("enc:"), b...), nil }
	decode := func(b []byte) ([]byte, error) { return bytes.TrimPrefix(b, []byte("enc:")), nil }

	added, err := d.AddTransferEncoding(Base64, encode)
	if err != nil {
		t.Fatalf("AddTransferEncoding: %v", err)
	}
	if added.Data == nil || !bytes.Equal(added.Data, []byte("enc:abc")) {
		t.Fatalf("AddTransferEncoding Data = %q, want %q", added.Data, "enc:abc")
	}
	if len(added.TransferEncoding) != 1 || added.TransferEncoding[0] != Base64 {
		t.Fatalf("TransferEncoding = %v", added.TransferEncoding)
	}

	// idempotent: adding again must not transform twice
	addedTwice, err := added.AddTransferEncoding(Base64, encode)
	if err != nil {
		t.Fatalf("AddTransferEncoding (twice): %v", err)
	}
	if !bytes.Equal(addedTwice.Data, added.Data) {
		t.Fatal("AddTransferEncoding must be idempotent")
	}

	// remove reverses
	removed, err := added.RemoveTransferEncoding(Base64, decode)
	if err != nil {
		t.Fatalf("RemoveTransferEncoding: %v", err)
	}
	if !bytes.Equal(removed.Data, []byte("abc")) {
		t.Fatalf("RemoveTransferEncoding Data = %q, want %q", removed.Data, "abc")
	}
	if len(removed.TransferEncoding) != 0 {
		t.Fatalf("TransferEncoding after remove = %v", removed.TransferEncoding)
	}
}

func TestSerializedDataImmutability(t *testing.T) {
	d := SerializedData{Data: []byte("abc"), TransferEncoding: []string{}}
	added, err := d.AddTransferEncoding(Base64, func(b []byte) ([]byte, error) { return b, nil })
	if err != nil {
		t.Fatalf("AddTransferEncoding: %v", err)
	}

	if len(d.TransferEncoding) != 0 {
		t.Fatal("AddTransferEncoding must not mutate the receiver")
	}
	if added.Data == nil {
		t.Fatal("added must have Data")
	}
}

func TestSchemaKeyStringAndParse(t *testing.T) {
	tests := []struct {
		name string
		key  SchemaKey
		want string
	}{
		{"with schema type", SchemaKey{Encoding: JSON, Provider: JACKSON, SchemaType: "order", SchemaVersion: "1"}, "json:jackson:order:1"},
		{"without schema type", SchemaKey{Encoding: JSON, Provider: JACKSON, SchemaVersion: "1"}, "json:jackson:1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.key.String(); got != tt.want {
				t.Fatalf("String() = %q, want %q", got, tt.want)
			}
			parsed, err := ParseSchemaKey(tt.want)
			if err != nil {
				t.Fatalf("ParseSchemaKey(%q) unexpected error: %v", tt.want, err)
			}
			if parsed != tt.key {
				t.Fatalf("ParseSchemaKey(%q) = %+v, want %+v", tt.want, parsed, tt.key)
			}
		})
	}
}

func TestParseSchemaKeyInvalid(t *testing.T) {
	for _, in := range []string{"", " ", "json:", ":jackson:1", "a:b:c:d:e", "json:jackson"} {
		if _, err := ParseSchemaKey(in); err == nil {
			t.Fatalf("ParseSchemaKey(%q) expected error, got nil", in)
		}
	}
}
