package core

import "testing"

func TestMergeQueuedMessagesPreservesAttachmentsAndSenderBoundary(t *testing.T) {
	e := &Engine{}
	e.SetMessageDeliveryMode("merge")
	state := &interactiveState{pendingMessages: []queuedMessage{
		{messageID: "1", userID: "alice", msgSessionKey: "chat", content: "one", files: []FileAttachment{{FileName: "one.txt"}}},
		{messageID: "2", userID: "alice", msgSessionKey: "chat", content: "two", images: []ImageAttachment{{FileName: "two.png"}}, replyCtx: "latest"},
		{messageID: "3", userID: "bob", msgSessionKey: "chat", content: "three"},
	}}
	got := e.popQueuedMessageLocked(state)
	if got.content != "one\n\ntwo" || got.messageID != "2" || got.replyCtx != "latest" || len(got.files) != 1 || len(got.images) != 1 {
		t.Fatalf("merged message = %+v", got)
	}
	if len(state.pendingMessages) != 1 || state.pendingMessages[0].userID != "bob" {
		t.Fatalf("remaining queue = %+v", state.pendingMessages)
	}
}

func TestQueueDeliveryModeDoesNotMerge(t *testing.T) {
	e := &Engine{}
	state := &interactiveState{pendingMessages: []queuedMessage{{content: "one"}, {content: "two"}}}
	got := e.popQueuedMessageLocked(state)
	if got.content != "one" || len(state.pendingMessages) != 1 {
		t.Fatalf("queued message = %+v, remaining = %+v", got, state.pendingMessages)
	}
}
