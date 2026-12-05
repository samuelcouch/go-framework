// Package session stores data for a visitor across HTTP requests.
//
// The [go.laravel.com/middleware.StartSession] middleware loads a [Session]
// before your handler runs and persists changes afterward. Access the current
// visitor's session from the request:
//
//	r.Session().Put("locale", "fr")
//	locale, _ := r.Session().Value[string]("locale")
//
// Session payloads are encoded as JSON, so values read back with [Session.Get]
// have their JSON types (numbers as float64, structs as maps), except a whole
// number past 2^53, which is an int64, or a uint64 above int64's range, so it
// stays exact. Use [Session.Value] to decode a value back into a concrete Go
// type.
//
// Built-in [Store] implementations include [MemoryStore], [FileStore], and
// [DatabaseStore].
package session

import (
	"cmp"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"slices"
	"sync"

	"go.laravel.com/internal/dot"
	"go.laravel.com/internal/scalar"
	"go.laravel.com/validation"
)

const (
	idLength    = 40
	oldInputKey = "_old_input"
	errorsKey   = "errors"
	alphabet    = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
)

// lenient replaces text that isn't UTF-8, which any client can send, rather
// than failing to encode it.
var lenient = jsontext.AllowInvalidUTF8(true)

// numbers decodes the session's numbers as a request's JSON body does, so an
// integer past 2^53, such as an ID from another system, stays exact.
var numbers = scalar.JSONNumbers(nil)

// Session holds one visitor's session data, flash values, and CSRF token. Keys
// support dot notation, so "cart.items" addresses the "items" key inside a
// nested "cart" map. A Session is safe for concurrent use.
type Session struct {
	mu        sync.Mutex
	id        string
	destroyed []string
	payload   payload
	// othersOf is the user whose other sessions this request ends, or "".
	othersOf string
}

// UserIDKey is the session key where package auth stores the signed-in user's
// ID as a string. [DatabaseStore] records this value in the user_id column.
const UserIDKey = "_auth.web.id"

// payload is what a store keeps for a session: everything but its ID.
type payload struct {
	Token string         `json:"token"`
	Data  map[string]any `json:"data"`
	// FlashNew are the keys of Data that the next request still reads, and
	// FlashOld are the keys this request removes when it ends.
	FlashNew    []string `json:"flash_new"`
	FlashOld    []string `json:"flash_old"`
	PreviousURL string   `json:"previous_url"`
}

// New constructs a [Session] with id and the encoded payload produced by
// [Session.Encode]. If id does not pass [ValidID], New replaces it with a
// fresh ID from [NewID] so a visitor cannot supply an arbitrary session ID.
// If encoded is nil or cannot be decoded, New starts an empty session with a
// fresh CSRF token.
func New(id string, encoded []byte) *Session {
	if !ValidID(id) {
		id = NewID()
	}

	s := &Session{id: id}
	if json.Unmarshal(encoded, &s.payload, numbers) != nil {
		s.payload = payload{}
	}
	if s.payload.Data == nil {
		s.payload.Data = map[string]any{}
	}
	if s.payload.Token == "" {
		s.payload.Token = random(idLength)
	}

	return s
}

// Encode serializes the session's payload (everything except its ID) to JSON
// for storage in a [Store].
func (s *Session) Encode() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()

	// The data holds only JSON values, so encoding it can't fail.
	encoded, _ := json.Marshal(s.payload, lenient)

	return encoded
}

// NewID returns a cryptographically random 40-character alphanumeric session
// ID.
func NewID() string {
	return random(idLength)
}

// ValidID reports whether id is a valid 40-character alphanumeric session ID.
func ValidID(id string) bool {
	if len(id) != idLength {
		return false
	}
	for _, c := range []byte(id) {
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9') {
			return false
		}
	}

	return true
}

func random(length int) string {
	var textArr [64]byte
	var bufArr [64]byte
	var text, buffer []byte
	if length <= len(textArr) {
		text = textArr[:0]
		buffer = bufArr[:length]
	} else {
		text = make([]byte, 0, length)
		buffer = make([]byte, length)
	}
	for len(text) < length {
		rand.Read(buffer)
		for _, b := range buffer {
			// Bytes at or above 248 would favor the start of the alphabet.
			if b < 248 && len(text) < length {
				text = append(text, alphabet[int(b)%len(alphabet)])
			}
		}
	}

	return string(text)
}

// ID returns the session's current ID.
func (s *Session) ID() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.id
}

// Get returns a deep copy of the value at key, or nil if key is absent.
func (s *Session) Get(key string) any {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, _ := dot.Get(s.payload.Data, key)

	return jsonCopy(value)
}

// Value reads the value at key and decodes it into T. It returns the zero
// value of T and false if key is missing, nil, or cannot be decoded into T.
func (s *Session) Value[T any](key string) (T, bool) {
	return decodeValue[T](s.Get(key))
}

func decodeValue[T any](value any) (T, bool) {
	var zero T
	if value == nil {
		return zero, false
	}
	if typed, ok := value.(T); ok {
		return typed, true
	}

	// The session holds only JSON values, so encoding one can't fail.
	encoded, _ := json.Marshal(value)
	var typed T
	if err := json.Unmarshal(encoded, &typed, numbers); err != nil {
		return zero, false
	}

	return typed, true
}

// Has reports whether key is present and holds a non-nil value.
func (s *Session) Has(key string) bool {
	return s.Get(key) != nil
}

// Exists reports whether key is present in the session, even if its value is
// nil.
func (s *Session) Exists(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, ok := dot.Get(s.payload.Data, key)

	return ok
}

// Put stores a JSON-cloned copy of value at key. It panics if value cannot be
// marshaled to JSON, such as a channel or function.
func (s *Session) Put(key string, value any) {
	value = jsonCopy(value)

	s.mu.Lock()
	defer s.mu.Unlock()

	dot.Set(s.payload.Data, key, value)
}

// jsonCopy returns value as a later request reads it back, and shares
// nothing with the caller, so changing either leaves the other alone.
func jsonCopy(value any) any {
	encoded, err := json.Marshal(value, lenient)
	if err != nil {
		panic(fmt.Sprintf("session: a %T can't be stored: %v", value, err))
	}

	var decoded any
	json.Unmarshal(encoded, &decoded, numbers)

	return decoded
}

// Pull reads the value at key, removes it from the session, and decodes it
// into T. It returns the zero value of T and false if key is missing, nil, or
// cannot be decoded into T.
func (s *Session) Pull[T any](key string) (T, bool) {
	s.mu.Lock()
	value, _ := dot.Get(s.payload.Data, key)
	dot.Forget(s.payload.Data, key)
	s.mu.Unlock()

	return decodeValue[T](value)
}

// Forget removes each key in keys from the session.
func (s *Session) Forget(keys ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, key := range keys {
		dot.Forget(s.payload.Data, key)
	}
}

// Flush removes all data, flash entries, and the previous URL from the
// session while keeping its CSRF token so open browser forms still submit.
func (s *Session) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.payload = payload{Token: s.payload.Token, Data: map[string]any{}}
}

// All returns a deep copy of all session data.
func (s *Session) All() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()

	return dot.Clone(s.payload.Data)
}

// Flash stores a JSON-cloned copy of value at key for the next request only.
// It panics if value cannot be marshaled to JSON.
func (s *Session) Flash(key string, value any) {
	value = jsonCopy(value)

	s.mu.Lock()
	defer s.mu.Unlock()

	dot.Set(s.payload.Data, key, value)
	s.payload.FlashNew = appendUnique(s.payload.FlashNew, key)
	s.payload.FlashOld = without(s.payload.FlashOld, key)
}

// Now stores a JSON-cloned copy of value at key for the current request only.
// It panics if value cannot be marshaled to JSON.
func (s *Session) Now(key string, value any) {
	value = jsonCopy(value)

	s.mu.Lock()
	defer s.mu.Unlock()

	dot.Set(s.payload.Data, key, value)
	s.payload.FlashOld = appendUnique(s.payload.FlashOld, key)
}

// Reflash preserves all flash data from the previous request for one more
// request.
func (s *Session) Reflash() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.payload.FlashNew = appendUnique(s.payload.FlashNew, s.payload.FlashOld...)
	s.payload.FlashOld = nil
}

// Keep preserves the specified flash keys for one more request.
func (s *Session) Keep(keys ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.payload.FlashNew = appendUnique(s.payload.FlashNew, keys...)
	s.payload.FlashOld = without(s.payload.FlashOld, keys...)
}

// AgeFlash removes flash data from the previous request and schedules the
// current request's flash data for removal on the next request.
// [go.laravel.com/middleware.StartSession] calls AgeFlash before saving the
// session.
func (s *Session) AgeFlash() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, key := range s.payload.FlashOld {
		dot.Forget(s.payload.Data, key)
	}
	s.payload.FlashOld, s.payload.FlashNew = s.payload.FlashNew, nil
}

// passwordFields are left out of old input at any nesting depth, so a password
// is never written to the session's store or sent back in a form.
var passwordFields = []string{"password", "password_confirmation", "current_password"}

// FlashInput flashes form input for the next request so a form can repopulate
// what the visitor typed. Password fields (password, password_confirmation,
// current_password) at any nesting depth and top-level _form are excluded
// automatically.
func (s *Session) FlashInput(input map[string]any) {
	if input == nil {
		s.flashCopied(oldInputKey, map[string]any{})
		return
	}
	copied, _ := jsonCopy(input).(map[string]any)
	kept := scrubInputMap(copied, true)

	s.flashCopied(oldInputKey, kept)
}

func (s *Session) flashCopied(key string, value any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	dot.Set(s.payload.Data, key, value)
	s.payload.FlashNew = appendUnique(s.payload.FlashNew, key)
	s.payload.FlashOld = without(s.payload.FlashOld, key)
}

func scrubInputMap(input map[string]any, root bool) map[string]any {
	kept := make(map[string]any, len(input))
	for key, value := range input {
		if slices.Contains(passwordFields, key) || (root && key == "_form") {
			continue
		}
		kept[key] = scrubInputValue(value)
	}

	return kept
}

func scrubInputValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		return scrubInputMap(v, false)
	case []any:
		kept := make([]any, len(v))
		for i, item := range v {
			kept[i] = scrubInputValue(item)
		}
		return kept
	default:
		return value
	}
}

// OldInput returns the value at key from the input flashed by the previous
// request, along with whether the key was present. An empty field submitted by
// the visitor is present with a nil value.
func (s *Session) OldInput(key string) (any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, ok := dot.Get(s.payload.Data, oldInputKey+"."+key)

	return jsonCopy(value), ok
}

// DefaultBag is the error bag name used when a form does not specify one.
const DefaultBag = "default"

// FlashErrors flashes validation errors for the next request while preserving
// field order. Pass bag to distinguish multiple forms on the same page, or ""
// to use [DefaultBag]. Other error bags flashed during the same request are
// preserved.
func (s *Session) FlashErrors(bag string, fields validation.Errors) {
	bags := s.ErrorBags()
	bags[cmp.Or(bag, DefaultBag)] = fields

	// Each bag is stored as a list, since the session keeps objects as maps,
	// which would lose the order of the fields.
	stored := make(map[string][]validation.FieldError, len(bags))
	for name, fields := range bags {
		stored[name] = fields
	}
	s.Flash(errorsKey, stored)
}

// Errors returns the validation errors flashed by the previous request for
// bag. Pass "" for [DefaultBag].
func (s *Session) Errors(bag string) validation.Errors {
	return s.ErrorBags()[cmp.Or(bag, DefaultBag)]
}

// ErrorBags returns all flashed validation error bags keyed by bag name.
func (s *Session) ErrorBags() map[string]validation.Errors {
	stored, _ := s.Value[map[string][]validation.FieldError](errorsKey)
	bags := make(map[string]validation.Errors, len(stored))
	for name, fields := range stored {
		bags[name] = fields
	}

	return bags
}

// Token returns the session's CSRF token.
func (s *Session) Token() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.payload.Token
}

// RegenerateToken replaces the session's CSRF token with a new random token.
func (s *Session) RegenerateToken() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.payload.Token = random(idLength)
}

// Regenerate assigns a new session ID and CSRF token while keeping the
// session's data. Call Regenerate when a user signs in to prevent session
// fixation attacks.
func (s *Session) Regenerate() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.payload.Token = random(idLength)
	s.destroyed = append(s.destroyed, s.id)
	s.id = NewID()
}

// Invalidate clears all session data and assigns a new session ID and CSRF
// token. Call Invalidate when a user signs out.
func (s *Session) Invalidate() {
	s.Flush()
	s.Regenerate()
}

// Destroyed returns the previous session IDs replaced by [Session.Regenerate]
// or [Session.Invalidate] during this request.
// [go.laravel.com/middleware.StartSession] deletes them from the [Store].
func (s *Session) Destroyed() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.destroyed)
}

// DestroyOtherSessions schedules the [Store] to delete every other session
// belonging to userID when this request saves the session, such as after a
// password change. This takes effect only when the store implements
// [UserSessions].
func (s *Session) DestroyOtherSessions(userID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.othersOf = userID
}

// OthersDestroyed returns the user ID passed to [Session.DestroyOtherSessions],
// or "" if none was set. [go.laravel.com/middleware.StartSession] reads this
// when saving the session.
func (s *Session) OthersDestroyed() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.othersOf
}

// PreviousURL returns the URL of the last page the visitor loaded, or "" if
// none has been recorded.
func (s *Session) PreviousURL() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.payload.PreviousURL
}

// SetPreviousURL records url as the last page the visitor loaded.
func (s *Session) SetPreviousURL(url string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.payload.PreviousURL = url
}

func appendUnique(keys []string, more ...string) []string {
	for _, key := range more {
		if !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}

	return keys
}

func without(keys []string, remove ...string) []string {
	return slices.DeleteFunc(keys, func(key string) bool {
		return slices.Contains(remove, key)
	})
}
