package core

import (
	"log/slog"
	"strings"
)

const (
	messageDeliveryQueue uint32 = iota
	messageDeliveryMerge
	messageDeliverySteer
)

// SetMessageDeliveryMode controls how ordinary messages arriving during a turn
// are delivered. Queue is the default; each project's mode can be reloaded.
func (e *Engine) SetMessageDeliveryMode(mode string) {
	switch mode {
	case "merge":
		e.messageDeliveryMode.Store(messageDeliveryMerge)
	case "steer":
		e.messageDeliveryMode.Store(messageDeliverySteer)
	default:
		e.messageDeliveryMode.Store(messageDeliveryQueue)
	}
}

// popQueuedMessageLocked removes the next request. In merge mode, consecutive
// messages from the same sender and chat become one request. Different senders
// retain their own prompts and reply contexts, even in shared sessions.
// The caller must hold state.mu and must have checked that the queue is nonempty.
func (e *Engine) popQueuedMessageLocked(state *interactiveState) queuedMessage {
	first := state.pendingMessages[0]
	state.pendingMessages = state.pendingMessages[1:]
	if e.messageDeliveryMode.Load() != messageDeliveryMerge {
		return first
	}
	parts := []string{first.content}
	for len(state.pendingMessages) > 0 {
		next := state.pendingMessages[0]
		if next.userID != first.userID || next.msgPlatform != first.msgPlatform ||
			next.msgSessionKey != first.msgSessionKey || next.channelKey != first.channelKey ||
			e.isQueuedUserMessageStaleForDrainLocked(state, next.userMessageTimeMs) {
			break
		}
		// Preserve all attachments, in arrival order, and reply to the latest
		// message in the batch. Each constituent remains recallable until pop.
		parts = append(parts, next.content)
		first.images = append(first.images, next.images...)
		first.files = append(first.files, next.files...)
		first.messageID = next.messageID
		first.replyCtx = next.replyCtx
		first.fromVoice = next.fromVoice
		first.silentEmpty = next.silentEmpty
		if next.userMessageTimeMs > first.userMessageTimeMs {
			first.userMessageTimeMs = next.userMessageTimeMs
		}
		state.pendingMessages = state.pendingMessages[1:]
	}
	first.content = strings.Join(parts, "\n\n")
	return first
}

// trySteerBusyMessage is called only after the busy lock has rejected a normal
// turn. The optional capability must never start a new turn. When no active
// turn exists, the normal queue path handles the startup/completion race.
func (e *Engine) trySteerBusyMessage(p Platform, msg *Message, key string, session *Session, sessions *SessionManager) bool {
	if e.messageDeliveryMode.Load() != messageDeliverySteer {
		return false
	}
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if state == nil {
		return false
	}
	state.steerMu.Lock()
	defer state.steerMu.Unlock()

	state.mu.Lock()
	steerer, supported := state.agentSession.(MessageSteerer)
	if !supported || state.stopped || state.pending != nil || len(state.pendingMessages) > 0 || !state.agentSession.Alive() {
		state.mu.Unlock()
		return false
	}
	if e.isStaleUserMessageLocked(state, msg.UserMessageTimeMs) {
		snap := userMessageWatermarkSnapshotLocked(state)
		e.logStaleUserMessageDropped("reject_before_steer", msg, key, snap)
		state.mu.Unlock()
		return true
	}
	activeMessageID := state.currentMessageID
	state.mu.Unlock()

	prompt := e.buildSenderPrompt(msg.Content, msg.UserID, msg.UserName, msg.Platform, msg.SessionKey, msg.ChannelKey)
	accepted, err := steerer.SteerMessage(prompt, msg.MessageID, msg.Images, msg.Files)
	if err != nil {
		// The server might have received a request whose response was lost.
		// Report failure rather than automatically replaying it as a new turn.
		slog.Warn("steering message failed", "session", key, "error", err)
		e.reply(p, msg.ReplyCtx, e.i18n.T(MsgPsSendFailed))
		return true
	}
	if !accepted {
		return false
	}
	session.TouchUserActivity()
	session.AddHistory("user", msg.Content)
	state.mu.Lock()
	if state.currentMessageID == activeMessageID && session.Busy() {
		if msg.UserMessageTimeMs > state.currentTurnUserMessageTimeMs {
			state.currentTurnUserMessageTimeMs = msg.UserMessageTimeMs
		}
	} else if msg.UserMessageTimeMs > state.lastCompletedUserMessageTimeMs {
		state.lastCompletedUserMessageTimeMs = msg.UserMessageTimeMs
	}
	state.mu.Unlock()
	sessions.Save()
	runMessageAccepted(msg)
	e.reply(p, msg.ReplyCtx, e.i18n.T(MsgPsSent))
	return true
}
