/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

// Package risk holds the risk class an operation declares at registration:
// what running it does beyond the platform's own state, read from what its
// handler does and never from its name.
//
// The declaration is read where something outside the operation decides how
// far to trust a call to it: an AI tool surface choosing whether a call runs
// at once, asks the person first or waits for an approval, and the hints it
// shows beside the tool. rpc.Handler carries it in its Risk field.
package risk

// Class is an operation's risk class. The zero value is Undeclared, which a
// reader treats as the highest risk.
type Class uint8

const (
	// Undeclared: the operation names no class.
	Undeclared Class = iota
	// Read: the operation changes nothing.
	Read
	// Internal: the operation changes the platform's own state and reaches
	// nothing outside it.
	Internal
	// External: the operation reaches outside the platform: it sends mail or
	// messages, calls a provider or a person's own service, or moves money.
	External
	// Destructive: the operation deletes something, or ends something that
	// cannot be brought back as it was.
	Destructive
)

// String returns the class's name as Parse reads it.
func (c Class) String() string {
	switch c {
	case Read:
		return "read"
	case Internal:
		return "internal"
	case External:
		return "external"
	case Destructive:
		return "destructive"
	default:
		return "undeclared"
	}
}

// Parse maps a class name to its Class. A name it does not know is Undeclared
// and reports false.
func Parse(name string) (Class, bool) {
	switch name {
	case "read":
		return Read, true
	case "internal":
		return Internal, true
	case "external":
		return External, true
	case "destructive":
		return Destructive, true
	default:
		return Undeclared, false
	}
}

// Declared reports whether c is one of the four classes.
func (c Class) Declared() bool {
	return c >= Read && c <= Destructive
}
