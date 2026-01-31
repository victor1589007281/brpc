package test

import (
	"go-brpc/brpc/flags"
	"testing"
)

func TestFlagBasic(t *testing.T) {
	flag := flags.NewFlag("test_int", 100)

	if flag.Get() != 100 {
		t.Errorf("Expected 100, got %d", flag.Get())
	}

	if !flag.Set(200) {
		t.Error("Set should succeed")
	}

	if flag.Get() != 200 {
		t.Errorf("Expected 200, got %d", flag.Get())
	}

	if flag.Name() != "test_int" {
		t.Errorf("Expected name 'test_int', got '%s'", flag.Name())
	}
}

func TestFlagWithValidator(t *testing.T) {
	flag := flags.NewFlagWithValidator("positive", 10, flags.PositiveInteger)

	// Valid positive value
	if !flag.Set(20) {
		t.Error("Should accept positive value")
	}
	if flag.Get() != 20 {
		t.Errorf("Expected 20, got %d", flag.Get())
	}

	// Invalid zero value
	if flag.Set(0) {
		t.Error("Should reject zero")
	}
	if flag.Get() != 20 {
		t.Error("Value should not change after rejected set")
	}

	// Invalid negative value
	if flag.Set(-1) {
		t.Error("Should reject negative")
	}
}

func TestNonNegativeValidator(t *testing.T) {
	flag := flags.NewFlagWithValidator("non_neg", 0, flags.NonNegativeInteger)

	if !flag.Set(0) {
		t.Error("Should accept zero")
	}

	if !flag.Set(100) {
		t.Error("Should accept positive")
	}

	if flag.Set(-1) {
		t.Error("Should reject negative")
	}
}

func TestFlagRegistry(t *testing.T) {
	registry := &flags.FlagRegistry{}

	flag1 := flags.NewFlag("flag1", "value1")
	flag2 := flags.NewFlag("flag2", 42)

	// Register
	if err := registry.Register("flag1", flag1); err != nil {
		t.Fatalf("Register flag1 failed: %v", err)
	}

	// Duplicate should fail
	if err := registry.Register("flag1", flag1); err == nil {
		t.Error("Duplicate register should fail")
	}

	if err := registry.Register("flag2", flag2); err != nil {
		t.Fatalf("Register flag2 failed: %v", err)
	}

	// Get
	f, ok := registry.Get("flag1")
	if !ok {
		t.Error("Should find flag1")
	}
	if f.(*flags.Flag[string]).Get() != "value1" {
		t.Error("flag1 value mismatch")
	}

	// Get non-existent
	_, ok = registry.Get("flag3")
	if ok {
		t.Error("Should not find flag3")
	}

	// List
	names := registry.List()
	if len(names) != 2 {
		t.Errorf("Expected 2 flags, got %d", len(names))
	}
}

func TestFlagRegistrySetFromString(t *testing.T) {
	registry := &flags.FlagRegistry{}

	boolFlag := flags.NewFlag("bool", false)
	intFlag := flags.NewFlag("int", 0)
	int64Flag := flags.NewFlag[int64]("int64", 0)
	floatFlag := flags.NewFlag("float", 0.0)
	strFlag := flags.NewFlag("str", "")

	registry.Register("bool", boolFlag)
	registry.Register("int", intFlag)
	registry.Register("int64", int64Flag)
	registry.Register("float", floatFlag)
	registry.Register("str", strFlag)

	// Set bool
	if err := registry.SetFromString("bool", "true"); err != nil {
		t.Fatalf("Set bool failed: %v", err)
	}
	if !boolFlag.Get() {
		t.Error("bool should be true")
	}

	// Set int
	if err := registry.SetFromString("int", "42"); err != nil {
		t.Fatalf("Set int failed: %v", err)
	}
	if intFlag.Get() != 42 {
		t.Errorf("int should be 42, got %d", intFlag.Get())
	}

	// Set int64
	if err := registry.SetFromString("int64", "9999999999"); err != nil {
		t.Fatalf("Set int64 failed: %v", err)
	}
	if int64Flag.Get() != 9999999999 {
		t.Errorf("int64 should be 9999999999, got %d", int64Flag.Get())
	}

	// Set float
	if err := registry.SetFromString("float", "3.14"); err != nil {
		t.Fatalf("Set float failed: %v", err)
	}
	if floatFlag.Get() < 3.13 || floatFlag.Get() > 3.15 {
		t.Errorf("float should be ~3.14, got %f", floatFlag.Get())
	}

	// Set string
	if err := registry.SetFromString("str", "hello"); err != nil {
		t.Fatalf("Set str failed: %v", err)
	}
	if strFlag.Get() != "hello" {
		t.Errorf("str should be 'hello', got '%s'", strFlag.Get())
	}

	// Invalid flag name
	if err := registry.SetFromString("nonexistent", "value"); err == nil {
		t.Error("Should fail for nonexistent flag")
	}

	// Invalid value
	if err := registry.SetFromString("int", "not_a_number"); err == nil {
		t.Error("Should fail for invalid int value")
	}
}

func TestGlobalFlagRegistry(t *testing.T) {
	// Get initial state
	initialFlags := flags.ListFlags()

	// Register a new flag
	flag, err := flags.RegisterFlag("global_test", 123, nil)
	if err != nil {
		t.Fatalf("RegisterFlag failed: %v", err)
	}

	if flag.Get() != 123 {
		t.Errorf("Expected 123, got %d", flag.Get())
	}

	// Should be in list now
	newFlags := flags.ListFlags()
	if len(newFlags) <= len(initialFlags) {
		t.Error("New flag should be in list")
	}

	// Get flag
	f, ok := flags.GetFlag("global_test")
	if !ok {
		t.Error("Should find global_test")
	}
	if f.(*flags.Flag[int]).Get() != 123 {
		t.Error("Value mismatch")
	}

	// Set flag
	if err := flags.SetFlag("global_test", "456"); err != nil {
		t.Fatalf("SetFlag failed: %v", err)
	}
	if flag.Get() != 456 {
		t.Errorf("Expected 456 after set, got %d", flag.Get())
	}
}

func TestMustRegisterFlag(t *testing.T) {
	// Should not panic
	flag := flags.MustRegisterFlag("must_test", "default", nil)
	if flag.Get() != "default" {
		t.Errorf("Expected 'default', got '%s'", flag.Get())
	}
}
