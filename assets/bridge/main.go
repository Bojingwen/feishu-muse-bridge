// feishubridge: Feishu (Lark) <-> Muse bridge daemon.
//
// Purpose: the user talks to Muse *himself* from a Feishu group.
// No third-party LLM is involved anywhere in this program.
//
// Flow:
//   Feishu group --(@bot, long-connection WS)--> this daemon
//     --> bridge-data/inbox/<message_id>.json
//     (file / image / audio / video messages are downloaded to
//      bridge-data/files/<message_id>/ and listed in the inbox JSON)
//     --> a Muse hook notices the file and wakes a Muse worker
//     --> Muse writes bridge-data/outbox/<message_id>.json
//     --> this daemon removes the "thinking" emoji reaction from the
//         user's message and sends Muse's reply as a fresh message
//         (a new message pushes a notification; editing a message
//         in place does not, and deleting a message leaves a
//         "recalled a message" trace in the chat)
//
// Thinking indicator: Feishu bots have NO native "typing…" indicator
// (no such API), so the daemon adds a THINKING emoji reaction to the
// user's message on receipt and removes it when the reply is sent.
// A reaction leaves no message in the chat and no recall trace.
// It works the same in p2p chats and in groups: the bot must be in
// the chat, and in groups only @-mentions are answered, so only
// those messages get a reaction.
//
// The daemon uses the Feishu long-connection mode (larkws), so it needs
// no public IP / callback URL. Anti-loop: events whose sender_type is
// "app" are dropped, and every message_id this daemon sends is recorded
// and dropped if it ever echoes back.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkapplication "github.com/larksuite/oapi-sdk-go/v3/service/application/v6"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

type Config struct {
	LarkAppID     string `json:"lark_app_id"`
	LarkAppSecret string `json:"lark_app_secret"`
	BotName       string `json:"bot_name,omitempty"` // fallback if the app-info API is not permitted
	// NicknameCalls: nickname wake-words, per designated group only.
	// A message in the listed chat that STARTS with the nickname is
	// answered without @, with the nickname stripped. Persona "" means
	// ordinary Muse, no preset identity (function 1); a non-empty
	// persona names a preset identity the worker should role-play
	// (function 2). Other groups and p2p chats are unaffected.
	NicknameCalls []NicknameCall `json:"nickname_calls,omitempty"`
}

type NicknameCall struct {
	ChatID   string `json:"chat_id"`
	ChatName string `json:"chat_name,omitempty"`
	Nickname string `json:"nickname"`
	Persona  string `json:"persona,omitempty"`
}

type InboxMsg struct {
	ID         string `json:"id"` // feishu message_id
	ChatID     string `json:"chat_id"`
	ChatType   string `json:"chat_type"` // group | p2p
	SenderID   string `json:"sender_id"`
	SenderName string `json:"sender_name,omitempty"`
	Text       string `json:"text"`
	ReceivedAt string `json:"received_at"`
	// Persona names a preset identity to role-play (function 2).
	// Empty means ordinary Muse with no preset identity (function 1
	// nickname call, @-mention, or p2p chat).
	Persona string `json:"persona,omitempty"`
	// Recovered marks messages the catch-up sweep fetched from chat
	// history after an outage (Feishu never redelivers events missed
	// while the long connection is down, so the bridge polls for them).
	Recovered bool `json:"recovered,omitempty"`
	// Attachments are files the user sent with (or as) this message,
	// downloaded by the daemon at receive time; see fetchAttachment.
	Attachments []InAttachment `json:"attachments,omitempty"`
}

// InAttachment is one user-sent file, downloaded to local disk.
type InAttachment struct {
	Kind  string `json:"kind"` // file | image | audio | video
	Name  string `json:"name"`
	Path  string `json:"path,omitempty"`  // local path when the download worked
	Error string `json:"error,omitempty"` // why the download failed, when it did
}

type Attachment struct {
	Path string `json:"path"`           // absolute path under ~/workspace
	Kind string `json:"kind,omitempty"` // image | video | file (inferred from extension when empty)
}

type OutboxMsg struct {
	ReplyTo     string       `json:"reply_to"` // original feishu message_id
	ChatID      string       `json:"chat_id"`
	Text        string       `json:"text"`
	Attachments []Attachment `json:"attachments,omitempty"`
}

var (
	rootDir   string
	botName   string
	larkCli   *lark.Client
	sentIDs   sync.Map // message_id -> time.Time, anti-loop registry
	pendingMu sync.Mutex
	pending   = map[string]string{} // original message_id -> placeholder message_id
	// nicknameCalls is the configured nickname wake-word list, loaded
	// from bridge.json in main(). Only the listed chats are affected.
	nicknameCalls []NicknameCall
)

// stripNicknameCall checks whether text in chatID starts with a
// configured nickname for that chat. If so it returns the text with
// the nickname (and any following separator/space) stripped, plus the
// configured persona ("" = no identity). A bare nickname with nothing
// after it keeps the original text, so the worker can answer with a
// greeting instead of seeing an empty message.
func stripNicknameCall(chatID, text string) (string, string, bool) {
	for _, c := range nicknameCalls {
		if c.ChatID != chatID || c.Nickname == "" {
			continue
		}
		if !strings.HasPrefix(text, c.Nickname) {
			continue
		}
		rest := strings.TrimSpace(strings.TrimLeft(text[len(c.Nickname):], " \t，、：:,.!?！？"))
		if rest == "" {
			return text, c.Persona, true
		}
		return rest, c.Persona, true
	}
	return "", "", false
}

// pendingPath is where the legacy placeholder map is persisted.
// LEGACY (pre-2026-11-30): kept only so old entries load without error;
// new messages no longer create placeholders, so nothing is added
// to or removed from this map anymore.
func pendingPath() string { return filepath.Join(rootDir, "pending.json") }

func loadPending() {
	data, err := os.ReadFile(pendingPath())
	if err != nil {
		return
	}
	m := map[string]string{}
	if err := json.Unmarshal(data, &m); err == nil {
		pendingMu.Lock()
		pending = m
		pendingMu.Unlock()
		logf("loaded %d pending placeholder(s) from disk", len(m))
	}
}

// savePending persists the placeholder map. Callers must hold pendingMu.
func savePending() {
	data, err := json.Marshal(pending)
	if err != nil {
		return
	}
	tmp := pendingPath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err == nil {
		os.Rename(tmp, pendingPath())
	}
}

// --- thinking reactions: THINKING emoji on the user's message ---
// Replaces the old "Muse 正在思考…" placeholder message (2026-11-30):
// a placeholder had to be edited (no push notification) or deleted
// (leaves a "recalled a message" trace). A reaction is attached to
// the user's own message, leaves no message of its own, and removing
// it leaves no trace. Map is original message_id -> reaction_id,
// persisted so a restart mid-thinking can still remove it on deliver.
var (
	reactionsMu sync.Mutex
	reactions   = map[string]string{}
)

func reactionsPath() string { return filepath.Join(rootDir, "reactions.json") }

func loadReactions() {
	data, err := os.ReadFile(reactionsPath())
	if err != nil {
		return
	}
	m := map[string]string{}
	if err := json.Unmarshal(data, &m); err == nil {
		reactionsMu.Lock()
		reactions = m
		reactionsMu.Unlock()
		logf("loaded %d thinking reaction(s) from disk", len(m))
	}
}

// saveReactions persists the reaction map. Callers must hold reactionsMu.
func saveReactions() {
	data, err := json.Marshal(reactions)
	if err != nil {
		return
	}
	tmp := reactionsPath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err == nil {
		os.Rename(tmp, reactionsPath())
	}
}

// addThinkingReaction puts a THINKING emoji on the user's message and
// records its reaction_id for later removal. Failure is logged, never
// fatal: the reply still goes out as a fresh message.
func addThinkingReaction(ctx context.Context, msgID string) {
	resp, err := larkCli.Im.MessageReaction.Create(ctx, larkim.NewCreateMessageReactionReqBuilder().
		MessageId(msgID).
		Body(larkim.NewCreateMessageReactionReqBodyBuilder().
			ReactionType(larkim.NewEmojiBuilder().EmojiType("THINKING").Build()).
			Build()).
		Build())
	if err == nil && resp.Success() && resp.Data != nil && resp.Data.ReactionId != nil {
		reactionsMu.Lock()
		reactions[msgID] = *resp.Data.ReactionId
		saveReactions()
		reactionsMu.Unlock()
		logf("thinking reaction added to %s", msgID)
	} else {
		logf("add thinking reaction to %s fail: err=%v resp=%v", msgID, err, resp)
	}
}

// removeThinkingReaction removes the THINKING emoji added for msgID, if any.
func removeThinkingReaction(ctx context.Context, msgID string) {
	reactionsMu.Lock()
	reactionID, ok := reactions[msgID]
	if ok {
		delete(reactions, msgID)
		saveReactions()
	}
	reactionsMu.Unlock()
	if !ok {
		return
	}
	delResp, delErr := larkCli.Im.MessageReaction.Delete(ctx, larkim.NewDeleteMessageReactionReqBuilder().
		MessageId(msgID).
		ReactionId(reactionID).
		Build())
	if delErr != nil || !delResp.Success() {
		logf("remove thinking reaction %s fail (continuing with reply): err=%v resp=%v", reactionID, delErr, delResp)
	} else {
		logf("thinking reaction removed from %s", msgID)
	}
}

// --- seen registry: every user message_id already handed to Muse ---
// Persisted so the catch-up sweep never re-enqueues a message that was
// already processed before a restart. Seeded on first run from the
// queue directories, whose filenames are message_ids.
var (
	seenMu  sync.Mutex
	seenIDs = map[string]int64{} // message_id -> unix seconds when seen
)

func seenPath() string { return filepath.Join(rootDir, "seen.json") }

func loadSeen() {
	seenMu.Lock()
	defer seenMu.Unlock()
	if data, err := os.ReadFile(seenPath()); err == nil {
		m := map[string]int64{}
		if err := json.Unmarshal(data, &m); err == nil {
			seenIDs = m
		}
	}
	if len(seenIDs) == 0 {
		now := time.Now().Unix()
		seed := func(dir string, stripPrefix bool) {
			entries, _ := os.ReadDir(filepath.Join(rootDir, dir))
			for _, e := range entries {
				name := e.Name()
				if !strings.HasSuffix(name, ".json") {
					continue
				}
				id := strings.TrimSuffix(name, ".json")
				if stripPrefix && len(id) > 16 { // sent/: "20060102-150405-<id>"
					id = id[16:]
				}
				if strings.HasPrefix(id, "om_") {
					seenIDs[id] = now
				}
			}
		}
		seed("inbox", false)
		seed("claimed", false)
		seed("done", false)
		seed("sent", true)
		if len(seenIDs) > 0 {
			logf("seen registry seeded with %d ids from queue dirs", len(seenIDs))
			saveSeenLocked()
		}
	}
	// Prune entries older than 7 days so the file stays small.
	cutoff := time.Now().Add(-7 * 24 * time.Hour).Unix()
	for id, ts := range seenIDs {
		if ts < cutoff {
			delete(seenIDs, id)
		}
	}
}

func saveSeenLocked() {
	data, err := json.Marshal(seenIDs)
	if err != nil {
		return
	}
	tmp := seenPath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err == nil {
		os.Rename(tmp, seenPath())
	}
}

func isSeen(id string) bool {
	seenMu.Lock()
	defer seenMu.Unlock()
	_, ok := seenIDs[id]
	return ok
}

func markSeen(id string) {
	if id == "" {
		return
	}
	seenMu.Lock()
	seenIDs[id] = time.Now().Unix()
	saveSeenLocked()
	seenMu.Unlock()
}

// --- chat registry: chat_id -> "group" | "p2p", learned from live
// events and the chat-info API; the sweep needs it for the group @ rule.
var (
	chatsMu   sync.Mutex
	chatTypes = map[string]string{}
)

func chatsPath() string { return filepath.Join(rootDir, "chats.json") }

func loadChats() {
	data, err := os.ReadFile(chatsPath())
	if err != nil {
		return
	}
	chatsMu.Lock()
	json.Unmarshal(data, &chatTypes)
	chatsMu.Unlock()
}

func noteChatType(chatID, chatType string) {
	if chatID == "" || chatType == "" {
		return
	}
	chatsMu.Lock()
	if chatTypes[chatID] != chatType {
		chatTypes[chatID] = chatType
		data, _ := json.Marshal(chatTypes)
		tmp := chatsPath() + ".tmp"
		if err := os.WriteFile(tmp, data, 0644); err == nil {
			os.Rename(tmp, chatsPath())
		}
	}
	chatsMu.Unlock()
}

// chatTypeOf resolves a chat's type. The bool reports whether the
// answer is certain (learned from a live event or the chat-info API).
// The chat-info API needs the im:chat:readonly scope; without it an
// unknown chat falls back to "group" but UNCERTAIN — and the sweep
// must not permanently skip that chat's messages based on a guess
// (a p2p chat misread as group would silently eat direct messages).
func chatTypeOf(ctx context.Context, chatID string) (string, bool) {
	chatsMu.Lock()
	t, ok := chatTypes[chatID]
	chatsMu.Unlock()
	if ok {
		return t, true
	}
	if resp, err := larkCli.Im.Chat.Get(ctx, larkim.NewGetChatReqBuilder().ChatId(chatID).Build()); err == nil && resp.Success() && resp.Data != nil {
		t = "group"
		if larkcore.StringValue(resp.Data.ChatMode) == "p2p" {
			t = "p2p"
		}
		noteChatType(chatID, t)
		return t, true
	}
	return "group", false
}

func knownChats() []string {
	set := map[string]bool{}
	chatsMu.Lock()
	for id := range chatTypes {
		set[id] = true
	}
	chatsMu.Unlock()
	entries, _ := os.ReadDir(filepath.Join(rootDir, "history"))
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".jsonl") {
			set[strings.TrimSuffix(e.Name(), ".jsonl")] = true
		}
	}
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func logf(format string, args ...interface{}) {
	fmt.Printf("%s "+format+"\n", append([]interface{}{time.Now().Format("2006-01-02 15:04:05")}, args...)...)
}

func markSent(id string) {
	if id != "" {
		sentIDs.Store(id, time.Now())
	}
}

func isSelfSent(id string) bool {
	v, ok := sentIDs.Load(id)
	if !ok {
		return false
	}
	if t, ok := v.(time.Time); ok && time.Since(t) > 10*time.Minute {
		sentIDs.Delete(id)
		return false
	}
	return true
}

func appendHistory(chatID, role, text string) {
	if chatID == "" {
		return
	}
	rec, _ := json.Marshal(map[string]interface{}{
		"ts": time.Now().Format(time.RFC3339), "role": role, "text": text,
	})
	f, err := os.OpenFile(filepath.Join(rootDir, "history", chatID+".jsonl"),
		os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()
	f.Write(append(rec, '\n'))
}

func markdownPost(text string) string {
	content, _ := larkim.NewMessagePost().ZhCn(
		larkim.NewMessagePostContent().AppendContent(
			[]larkim.MessagePostElement{&postMarkdown{Text: text}},
		).Build()).Build()
	return content
}

type postMarkdown struct{ Text string }

func (m *postMarkdown) Tag() string  { return "md" }
func (m *postMarkdown) IsPost()      {}
func (m *postMarkdown) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]interface{}{"tag": "md", "text": m.Text})
}

// extractText returns (cleanText, atBot) for text and post messages.
func extractText(msg *larkim.P2MessageReceiveV1) (string, bool) {
	if msg.Event == nil || msg.Event.Message == nil {
		return "", false
	}
	m := msg.Event.Message
	atBot := false
	var mentionKey string
	for _, at := range m.Mentions {
		if botName != "" && larkcore.StringValue(at.Name) == botName {
			atBot = true
			mentionKey = larkcore.StringValue(at.Key)
		}
	}
	if len(m.Mentions) > 0 && botName == "" {
		atBot = true // bot name unknown: any mention counts
	}
	switch larkcore.StringValue(m.MessageType) {
	case larkim.MsgTypeText:
		var body struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(larkcore.StringValue(m.Content)), &body); err != nil {
			return "", atBot
		}
		text := body.Text
		if mentionKey != "" {
			text = strings.ReplaceAll(text, mentionKey, "")
		}
		if botName != "" {
			// Some clients send "@botname" as plain text with no mentions
			// array (seen live 2026-11-18); count that as an @ too.
			if strings.Contains(text, "@"+botName) {
				atBot = true
			}
			text = strings.ReplaceAll(text, "@"+botName, "")
		}
		return strings.TrimSpace(text), atBot
	case larkim.MsgTypePost:
		var post struct {
			Content [][]struct {
				Tag  string `json:"tag"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal([]byte(larkcore.StringValue(m.Content)), &post); err != nil {
			return "", atBot
		}
		var parts []string
		for _, line := range post.Content {
			for _, el := range line {
				if el.Tag == "text" {
					parts = append(parts, el.Text)
				}
			}
		}
		return strings.TrimSpace(strings.Join(parts, " ")), atBot
	}
	return "", atBot
}

func onMessage(ctx context.Context, msg *larkim.P2MessageReceiveV1) error {
	if msg == nil || msg.Event == nil || msg.Event.Message == nil {
		return nil
	}
	// Anti-loop layer 1: never react to app/bot-sent messages.
	if msg.Event.Sender != nil && larkcore.StringValue(msg.Event.Sender.SenderType) == "app" {
		logf("anti-loop: dropped app-sent event")
		return nil
	}
	msgID := larkcore.StringValue(msg.Event.Message.MessageId)
	// Anti-loop layer 2: never react to our own sent message_ids echoing back.
	if isSelfSent(msgID) {
		logf("anti-loop: dropped own message echo %s", msgID)
		return nil
	}
	// Dedupe layer 3: Feishu can redeliver a real-time event minutes
	// late (after a WS drop/reconnect). If the catch-up sweep already
	// recovered this message, it is in the seen registry — drop the
	// duplicate instead of answering the same question twice.
	if isSeen(msgID) {
		logf("dedupe: dropped already-seen event %s", msgID)
		return nil
	}
	if msg.Event.Sender == nil || msg.Event.Sender.SenderId == nil {
		logf("dropped event without sender id")
		return nil
	}

	text, atBot := extractText(msg)
	chatType := larkcore.StringValue(msg.Event.Message.ChatType)
	chatID := larkcore.StringValue(msg.Event.Message.ChatId)
	persona := ""
	if chatType == "group" && !atBot {
		// Nickname call (function 1/2): in a designated group, a
		// message STARTING with the configured nickname answers
		// without @. Anything else in a group still needs @.
		if rest, p, ok := stripNicknameCall(chatID, text); ok {
			atBot = true
			text = rest
			persona = p
			logf("nickname call in chat %s: persona=%q text=%q", chatID, persona, text)
		} else {
			return nil // group chats: only when @'d or nickname-called
		}
	}
	// File / image / audio / video messages carry no text; download
	// what the user sent so Muse can actually read it.
	var atts []InAttachment
	if att := fetchAttachment(ctx, msgID, larkcore.StringValue(msg.Event.Message.MessageType), larkcore.StringValue(msg.Event.Message.Content)); att != nil {
		atts = append(atts, *att)
	}
	if strings.TrimSpace(text) == "" && len(atts) == 0 {
		return nil // nothing to answer (sticker etc.)
	}

	chatID = larkcore.StringValue(msg.Event.Message.ChatId)
	senderID := larkcore.StringValue(msg.Event.Sender.SenderId.OpenId)
	if senderID == "" {
		senderID = larkcore.StringValue(msg.Event.Sender.SenderId.UserId)
	}

	noteChatType(chatID, chatType)
	enqueue(ctx, InboxMsg{
		ID: msgID, ChatID: chatID, ChatType: chatType, SenderID: senderID,
		Text: text, ReceivedAt: time.Now().Format(time.RFC3339),
		Persona: persona,
		Attachments: atts,
	})
	return nil
}

// --- inbound attachments --------------------------------------------
// Events for file / image / audio / media messages carry only a key;
// the bytes live behind the message-resource API. Download them at
// receive time so the worker can read what the user actually sent
// (before this, a file sent in Feishu simply never reached Muse).
// A size cap keeps a huge file from filling the disk, and a failed
// download rides along in the inbox entry as an error instead of
// silently dropping the user's file.

const maxInAttachmentBytes = 100 << 20 // 100 MB

func sanitizeFileName(name, fallback string) string {
	name = filepath.Base(strings.TrimSpace(name))
	name = strings.Map(func(r rune) rune {
		if r == '/' || r == '\\' || r < 0x20 {
			return '_'
		}
		return r
	}, name)
	if name == "" || name == "." || name == ".." {
		return fallback
	}
	return name
}

func fetchAttachment(ctx context.Context, msgID, msgType, content string) *InAttachment {
	var body struct {
		FileKey  string `json:"file_key"`
		FileName string `json:"file_name"`
		ImageKey string `json:"image_key"`
	}
	if err := json.Unmarshal([]byte(content), &body); err != nil {
		return nil
	}
	att := &InAttachment{Name: body.FileName}
	dlType := "file"
	switch msgType {
	case larkim.MsgTypeFile:
		att.Kind = "file"
	case larkim.MsgTypeAudio:
		att.Kind = "audio"
	case larkim.MsgTypeMedia:
		att.Kind = "video"
	case larkim.MsgTypeImage:
		att.Kind = "image"
		dlType = "image"
		body.FileKey = body.ImageKey
	default:
		return nil
	}
	if body.FileKey == "" {
		return nil
	}
	resp, err := larkCli.Im.MessageResource.Get(ctx, larkim.NewGetMessageResourceReqBuilder().
		MessageId(msgID).FileKey(body.FileKey).Type(dlType).Build())
	if err != nil || resp == nil || !resp.Success() || resp.File == nil {
		att.Error = fmt.Sprintf("download failed (err=%v)", err)
		if resp != nil && !resp.Success() {
			att.Error = fmt.Sprintf("download failed (code=%d msg=%s)", resp.Code, resp.Msg)
		}
		if att.Name == "" {
			att.Name = att.Kind + " (unnamed)"
		}
		logf("attachment download fail msg=%s kind=%s: %s", msgID, att.Kind, att.Error)
		return att
	}
	if att.Name == "" {
		att.Name = resp.FileName
	}
	name := sanitizeFileName(att.Name, att.Kind+"_"+msgID)
	dir := filepath.Join(rootDir, "files", msgID)
	if err := os.MkdirAll(dir, 0755); err != nil {
		att.Error = "store failed: " + err.Error()
		return att
	}
	dst := filepath.Join(dir, name)
	f, err := os.Create(dst)
	if err != nil {
		att.Error = "store failed: " + err.Error()
		return att
	}
	written, copyErr := io.Copy(f, io.LimitReader(resp.File, maxInAttachmentBytes+1))
	f.Close()
	if copyErr != nil || written > maxInAttachmentBytes {
		os.Remove(dst)
		if copyErr != nil {
			att.Error = "store failed: " + copyErr.Error()
		} else {
			att.Error = "file larger than 100 MB, not downloaded"
		}
		logf("attachment store fail msg=%s: %s", msgID, att.Error)
		return att
	}
	att.Name = name
	att.Path = dst
	logf("attachment saved msg=%s kind=%s name=%q bytes=%d", msgID, att.Kind, name, written)
	return att
}

// enqueue hands one user message to Muse: inbox file, history entry,
// seen registry, and a THINKING emoji reaction on the user's message
// (the "typing…" stand-in; see the header comment). Used by the live
// event path and by the catch-up sweep.
func enqueue(ctx context.Context, in InboxMsg) {
	msgID := in.ID
	markSeen(msgID)
	data, _ := json.MarshalIndent(in, "", "  ")
	tmp := filepath.Join(rootDir, "inbox", "."+msgID+".tmp")
	final := filepath.Join(rootDir, "inbox", msgID+".json")
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		logf("write inbox fail: %v", err)
		return
	}
	if err := os.Rename(tmp, final); err != nil {
		logf("rename inbox fail: %v", err)
		return
	}
	histText := in.Text
	if histText == "" && len(in.Attachments) > 0 {
		histText = "[attachment: " + in.Attachments[0].Name + "]"
	}
	appendHistory(in.ChatID, "user", histText)
	if in.Recovered {
		logf("inbox <- %s chat=%s text=%q (recovered after outage)", msgID, in.ChatID, in.Text)
	} else {
		logf("inbox <- %s chat=%s text=%q", msgID, in.ChatID, in.Text)
	}

	// Thinking indicator: a THINKING emoji reaction on the user's own
	// message, so the chat sees Muse is on it without a placeholder
	// message that later needs editing (no push) or deleting (recall
	// trace). The outbox watcher removes it when the reply is sent.
	addThinkingReaction(ctx, msgID)
}

// --- catch-up sweep -------------------------------------------------
// Feishu long connections are push-only: events that occur while the
// client is offline (VM replacement, process death, WS drop) are never
// redelivered — the message is simply gone. The WeChat iLink bridge
// never loses messages because its server holds a poll cursor. The equivalent fix here: after any outage, fetch each
// known chat's recent history through the message-list API and enqueue
// whatever the live path missed. The seen registry dedupes, so the
// sweep can run on a timer as well as at startup. Group chats need the
// im:message.group_msg scope for this API; without it the list call
// fails (logged, throttled) and only p2p chats are swept.

var (
	sweepMu      sync.Mutex
	sweepErrLog  = map[string]time.Time{}
	sweepErrMu   sync.Mutex
)

func sweepLogErr(chatID string, err error, resp *larkim.ListMessageResp) {
	sweepErrMu.Lock()
	last := sweepErrLog[chatID]
	if time.Since(last) < time.Hour {
		sweepErrMu.Unlock()
		return
	}
	sweepErrLog[chatID] = time.Now()
	sweepErrMu.Unlock()
	if resp != nil && !resp.Success() {
		logf("sweep: list messages for chat %s failed: code=%d msg=%s (group chats need the im:message.group_msg scope)", chatID, resp.Code, resp.Msg)
		return
	}
	logf("sweep: list messages for chat %s failed: %v", chatID, err)
}

// extractListText mirrors extractText for message-list API items.
func extractListText(item *larkim.Message) (string, bool) {
	atBot := false
	var mentionKey string
	for _, at := range item.Mentions {
		if botName != "" && larkcore.StringValue(at.Name) == botName {
			atBot = true
			mentionKey = larkcore.StringValue(at.Key)
		}
	}
	if len(item.Mentions) > 0 && botName == "" {
		atBot = true
	}
	if item.Body == nil {
		return "", atBot
	}
	content := larkcore.StringValue(item.Body.Content)
	switch larkcore.StringValue(item.MsgType) {
	case larkim.MsgTypeText:
		var body struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(content), &body); err != nil {
			return "", atBot
		}
		text := body.Text
		if mentionKey != "" {
			text = strings.ReplaceAll(text, mentionKey, "")
		}
		if botName != "" {
			if strings.Contains(text, "@"+botName) {
				atBot = true
			}
			text = strings.ReplaceAll(text, "@"+botName, "")
		}
		return strings.TrimSpace(text), atBot
	case larkim.MsgTypePost:
		type el struct {
			Tag  string `json:"tag"`
			Text string `json:"text"`
		}
		var post struct {
			Content [][]el `json:"content"`
			ZhCn    struct {
				Content [][]el `json:"content"`
			} `json:"zh_cn"`
		}
		if err := json.Unmarshal([]byte(content), &post); err != nil {
			return "", atBot
		}
		rows := post.Content
		if len(rows) == 0 {
			rows = post.ZhCn.Content
		}
		var parts []string
		for _, line := range rows {
			for _, e := range line {
				if e.Tag == "text" {
					parts = append(parts, e.Text)
				}
			}
		}
		return strings.TrimSpace(strings.Join(parts, " ")), atBot
	}
	return "", atBot
}

func sweepMissed(ctx context.Context, lookback time.Duration) {
	if !sweepMu.TryLock() {
		return
	}
	defer sweepMu.Unlock()
	end := time.Now()
	start := end.Add(-lookback)
	recovered := 0
	for _, chatID := range knownChats() {
		chatType, typeCertain := chatTypeOf(ctx, chatID)
		var cands []InboxMsg
		pageToken := ""
		for page := 0; page < 10; page++ {
			b := larkim.NewListMessageReqBuilder().
				ContainerIdType("chat").
				ContainerId(chatID).
				StartTime(strconv.FormatInt(start.Unix(), 10)).
				EndTime(strconv.FormatInt(end.Unix(), 10)).
				SortType(larkim.SortTypeListMessageByCreateTimeAsc).
				PageSize(50)
			if pageToken != "" {
				b = b.PageToken(pageToken)
			}
			resp, err := larkCli.Im.Message.List(ctx, b.Build())
			if err != nil || resp == nil || !resp.Success() {
				sweepLogErr(chatID, err, resp)
				break
			}
			for _, item := range resp.Data.Items {
				if item == nil || larkcore.BoolValue(item.Deleted) {
					continue
				}
				if item.Sender == nil || larkcore.StringValue(item.Sender.SenderType) != "user" {
					continue // app/anonymous: never react to bots or ourselves
				}
				msgID := larkcore.StringValue(item.MessageId)
				if msgID == "" || isSeen(msgID) || isSelfSent(msgID) {
					continue
				}
				text, atBot := extractListText(item)
				persona := ""
				if chatType == "group" && !atBot {
					// Nickname call, same rule as the live path.
					if rest, p, ok := stripNicknameCall(chatID, text); ok {
						atBot = true
						text = rest
						persona = p
					} else {
						// Deliberately skipped — but only burn the id into
						// the seen registry when the chat type is certain;
						// a guessed "group" must not eat a p2p message.
						if typeCertain {
							markSeen(msgID)
						}
						continue
					}
				}
				var itemAtts []InAttachment
				if item.Body != nil {
					if att := fetchAttachment(ctx, msgID, larkcore.StringValue(item.MsgType), larkcore.StringValue(item.Body.Content)); att != nil {
						itemAtts = append(itemAtts, *att)
					}
				}
				if strings.TrimSpace(text) == "" && len(itemAtts) == 0 {
					markSeen(msgID)
					continue
				}
				created := time.Now()
				if ms, perr := strconv.ParseInt(larkcore.StringValue(item.CreateTime), 10, 64); perr == nil && ms > 0 {
					created = time.UnixMilli(ms)
				}
				cands = append(cands, InboxMsg{
					ID: msgID, ChatID: chatID, ChatType: chatType,
					SenderID: larkcore.StringValue(item.Sender.Id),
					Text: text, ReceivedAt: created.Format(time.RFC3339),
					Persona: persona,
					Recovered: true, Attachments: itemAtts,
				})
			}
			if !larkcore.BoolValue(resp.Data.HasMore) {
				break
			}
			pageToken = larkcore.StringValue(resp.Data.PageToken)
			if pageToken == "" {
				break
			}
		}
		// Deliver this chat's catch-up as ONE entry when several
		// messages piled up during the outage: a single Muse turn
		// answers the whole backlog instead of draining it message by
		// message (8 separate turns took ~7 minutes on 2026-11-20).
		if len(cands) == 1 {
			enqueue(ctx, cands[0])
			recovered++
		} else if len(cands) > 1 {
			var lines []string
			var mergedAtts []InAttachment
			for _, c := range cands {
				if c.Text != "" {
					lines = append(lines, c.Text)
				}
				mergedAtts = append(mergedAtts, c.Attachments...)
				markSeen(c.ID)
			}
			merged := cands[len(cands)-1]
			merged.Text = strings.Join(lines, "\n")
			merged.Attachments = mergedAtts
			enqueue(ctx, merged)
			recovered += len(cands)
			logf("sweep: chat %s: merged %d missed messages into one catch-up entry", chatID, len(cands))
		}
	}
	if recovered > 0 {
		logf("sweep: recovered %d missed message(s)", recovered)
	}
}

// sweepLoop runs the catch-up sweep shortly after startup (24h
// lookback, covering overnight outages) and then every 2 minutes
// (30min lookback) so even brief WS blips self-heal.
func sweepLoop(ctx context.Context) {
	time.Sleep(5 * time.Second)
	sweepMissed(ctx, 24*time.Hour)
	t := time.NewTicker(2 * time.Minute)
	defer t.Stop()
	for range t.C {
		sweepMissed(ctx, 30*time.Minute)
	}
}

// watchOutbox polls for Muse's replies and delivers them to Feishu.
func watchOutbox(ctx context.Context) {
	outDir := filepath.Join(rootDir, "outbox")
	sentDir := filepath.Join(rootDir, "sent")
	for {
		entries, _ := filepath.Glob(filepath.Join(outDir, "*.json"))
		sort.Strings(entries)
		for _, path := range entries {
			data, err := os.ReadFile(path)
			if err != nil {
				continue
			}
			var out OutboxMsg
			if err := json.Unmarshal(data, &out); err != nil || (out.Text == "" && len(out.Attachments) == 0) {
				logf("bad outbox file %s: %v", path, err)
				os.Rename(path, path+".bad")
				continue
			}
			deliver(ctx, out)
			stamp := time.Now().Format("20060102-150405")
			os.Rename(path, filepath.Join(sentDir, stamp+"-"+filepath.Base(path)))
		}
		time.Sleep(2 * time.Second)
	}
}

func deliver(ctx context.Context, out OutboxMsg) {
	// Remove the THINKING reaction first: the reply goes out as a
	// fresh message (which pushes a notification), and the reaction
	// removal leaves no trace in the chat.
	// NOTE: the legacy `pending` placeholder map is deliberately NOT
	// touched here — its remaining entries are from replies already
	// delivered by editing in place, and deleting those messages
	// would recall live replies.
	removeThinkingReaction(ctx, out.ReplyTo)

	text := out.Text
	if text == "" && len(out.Attachments) > 0 {
		text = "附件如下："
	}

	// Reply to the original message.
	resp, err := larkCli.Im.Message.Reply(ctx, larkim.NewReplyMessageReqBuilder().
		MessageId(out.ReplyTo).
		Body(larkim.NewReplyMessageReqBodyBuilder().
			MsgType(larkim.MsgTypePost).
			Content(markdownPost(text)).
			Build()).
		Build())
	if err == nil && resp.Success() {
		if resp.Data != nil && resp.Data.MessageId != nil {
			markSent(*resp.Data.MessageId)
		}
		appendHistory(out.ChatID, "assistant", text)
		logf("outbox -> replied to %s", out.ReplyTo)
		deliverAttachments(ctx, out)
		return
	}
	// Last resort: post a fresh message into the chat.
	resp2, err2 := larkCli.Im.Message.Create(ctx, larkim.NewCreateMessageReqBuilder().
		ReceiveIdType(larkim.ReceiveIdTypeChatId).
		Body(larkim.NewCreateMessageReqBodyBuilder().
			MsgType(larkim.MsgTypePost).
			ReceiveId(out.ChatID).
			Content(markdownPost(text)).
			Build()).
		Build())
	if err2 == nil && resp2.Success() {
		if resp2.Data != nil && resp2.Data.MessageId != nil {
			markSent(*resp2.Data.MessageId)
		}
		appendHistory(out.ChatID, "assistant", text)
		logf("outbox -> created message in chat %s", out.ChatID)
		deliverAttachments(ctx, out)
		return
	}
	logf("deliver FAILED for %s: reply err=%v, create err=%v", out.ReplyTo, err, err2)
}

// --- attachments: upload to Feishu, then send as replies ---

func attachmentKind(a Attachment) string {
	if a.Kind != "" {
		return a.Kind
	}
	switch strings.ToLower(filepath.Ext(a.Path)) {
	case ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp":
		return "image"
	case ".mp4", ".mov", ".avi", ".mkv":
		return "video"
	}
	return "file"
}

func feishuFileType(path string) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".mp4":
		return "mp4"
	case ".pdf":
		return "pdf"
	case ".doc", ".docx":
		return "doc"
	case ".xls", ".xlsx":
		return "xls"
	case ".ppt", ".pptx":
		return "ppt"
	case ".opus":
		return "opus"
	}
	return "stream"
}

func uploadImage(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	resp, err := larkCli.Im.Image.Create(ctx, larkim.NewCreateImageReqBuilder().
		Body(larkim.NewCreateImageReqBodyBuilder().ImageType("message").Image(f).Build()).
		Build())
	if err != nil {
		return "", err
	}
	if !resp.Success() {
		return "", fmt.Errorf("image upload code=%d msg=%s", resp.Code, resp.Msg)
	}
	return larkcore.StringValue(resp.Data.ImageKey), nil
}

func uploadFile(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	resp, err := larkCli.Im.File.Create(ctx, larkim.NewCreateFileReqBuilder().
		Body(larkim.NewCreateFileReqBodyBuilder().
			FileType(feishuFileType(path)).
			FileName(filepath.Base(path)).
			File(f).
			Build()).
		Build())
	if err != nil {
		return "", err
	}
	if !resp.Success() {
		return "", fmt.Errorf("file upload code=%d msg=%s", resp.Code, resp.Msg)
	}
	return larkcore.StringValue(resp.Data.FileKey), nil
}

// prepareVideo makes a Feishu-client-friendly copy of an mp4: it remuxes
// with the moov atom at the front (+faststart, required by several mobile
// clients or the video shows as unplayable) and extracts a cover frame.
// Returns (pathToSend, coverPath); on any ffmpeg failure it falls back to
// the original file and no cover.
func prepareVideo(src string) (string, string) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		return src, ""
	}
	dir := filepath.Join(rootDir, "tmp-video")
	os.MkdirAll(dir, 0755)
	base := strings.TrimSuffix(filepath.Base(src), filepath.Ext(src))
	fast := filepath.Join(dir, base+"-faststart.mp4")
	if out, err := exec.Command(ffmpeg, "-y", "-v", "error", "-i", src,
		"-c", "copy", "-movflags", "+faststart", fast).CombinedOutput(); err != nil {
		logf("faststart remux fail (%s): %v %s", src, err, string(out))
		return src, ""
	}
	cover := filepath.Join(dir, base+"-cover.jpg")
	if err := exec.Command(ffmpeg, "-y", "-v", "error", "-i", fast,
		"-frames:v", "1", "-q:v", "3", cover).Run(); err != nil {
		logf("cover extract fail (%s): %v", src, err)
		return fast, ""
	}
	return fast, cover
}

func deliverAttachments(ctx context.Context, out OutboxMsg) {
	home, _ := os.UserHomeDir()
	allowedPrefix := filepath.Join(home, "workspace") + string(os.PathSeparator)
	for _, a := range out.Attachments {
		kind := attachmentKind(a)
		if !strings.HasPrefix(a.Path, allowedPrefix) {
			logf("attachment refused (outside workspace): %s", a.Path)
			continue
		}
		var msgType, content string
		var err error
		switch kind {
		case "image":
			var key string
			key, err = uploadImage(ctx, a.Path)
			if err == nil {
				b, _ := json.Marshal(map[string]string{"image_key": key})
				msgType, content = larkim.MsgTypeImage, string(b)
			}
		case "video":
			sendPath, coverPath := prepareVideo(a.Path)
			var key string
			key, err = uploadFile(ctx, sendPath)
			if err == nil {
				body := map[string]string{"file_key": key}
				// Feishu clients show a black/unplayable tile without a
				// cover image_key; attach the extracted first frame.
				if coverPath != "" {
					if ikey, ierr := uploadImage(ctx, coverPath); ierr == nil && ikey != "" {
						body["image_key"] = ikey
					} else {
						logf("video cover upload fail: %v", ierr)
					}
				}
				b, _ := json.Marshal(body)
				msgType, content = larkim.MsgTypeMedia, string(b)
			}
		default: // file
			var key string
			key, err = uploadFile(ctx, a.Path)
			if err == nil {
				b, _ := json.Marshal(map[string]string{"file_key": key})
				msgType, content = larkim.MsgTypeFile, string(b)
			}
		}
		if err != nil {
			logf("attachment upload FAILED %s: %v", a.Path, err)
			continue
		}
		resp, rerr := larkCli.Im.Message.Reply(ctx, larkim.NewReplyMessageReqBuilder().
			MessageId(out.ReplyTo).
			Body(larkim.NewReplyMessageReqBodyBuilder().MsgType(msgType).Content(content).Build()).
			Build())
		if rerr == nil && resp.Success() {
			if resp.Data != nil && resp.Data.MessageId != nil {
				markSent(*resp.Data.MessageId)
			}
			appendHistory(out.ChatID, "assistant", "["+kind+"] "+filepath.Base(a.Path))
			logf("attachment sent: %s (%s)", a.Path, kind)
			continue
		}
		// Fallback: create in chat.
		resp2, cerr := larkCli.Im.Message.Create(ctx, larkim.NewCreateMessageReqBuilder().
			ReceiveIdType(larkim.ReceiveIdTypeChatId).
			Body(larkim.NewCreateMessageReqBodyBuilder().MsgType(msgType).ReceiveId(out.ChatID).Content(content).Build()).
			Build())
		if cerr == nil && resp2.Success() {
			if resp2.Data != nil && resp2.Data.MessageId != nil {
				markSent(*resp2.Data.MessageId)
			}
			appendHistory(out.ChatID, "assistant", "["+kind+"] "+filepath.Base(a.Path))
			logf("attachment sent (create): %s (%s)", a.Path, kind)
		} else {
			logf("attachment send FAILED %s: reply err=%v create err=%v", a.Path, rerr, cerr)
		}
	}
}

func main() {
	confPath := flag.String("conf", "", "json config with lark_app_id / lark_app_secret")
	root := flag.String("root", "", "bridge-data root directory")
	flag.Parse()

	home, _ := os.UserHomeDir()
	if *root == "" {
		*root = filepath.Join(home, "workspace", "feishu-bridge", "bridge-data")
	}
	rootDir = *root
	for _, sub := range []string{"inbox", "outbox", "claimed", "done", "sent", "history", "files"} {
		os.MkdirAll(filepath.Join(rootDir, sub), 0755)
	}
	if *confPath == "" {
		*confPath = filepath.Join(home, "workspace", "feishu-bridge", "config", "bridge.json")
	}
	data, err := os.ReadFile(*confPath)
	if err != nil {
		logf("FATAL: read config %s: %v", *confPath, err)
		os.Exit(1)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		logf("FATAL: parse config: %v", err)
		os.Exit(1)
	}
	if cfg.LarkAppID == "" || cfg.LarkAppSecret == "" ||
		strings.Contains(cfg.LarkAppID, "xxxx") || strings.Contains(cfg.LarkAppSecret, "REPLACE") {
		logf("FATAL: lark_app_id / lark_app_secret not filled in %s", *confPath)
		os.Exit(2)
	}

	loadPending()
	loadReactions()
	loadSeen()
	nicknameCalls = cfg.NicknameCalls
	if len(nicknameCalls) > 0 {
		for _, c := range nicknameCalls {
			logf("nickname call: chat %s (%s) nickname=%q persona=%q", c.ChatID, c.ChatName, c.Nickname, c.Persona)
		}
	}
	loadChats()

	ctx := context.Background()
	larkCli = lark.NewClient(cfg.LarkAppID, cfg.LarkAppSecret, lark.WithLogger(stdLogger{}))

	// Learn the bot's display name so group @ detection works.
	if resp, err := larkCli.Application.Application.Get(ctx,
		larkapplication.NewGetApplicationReqBuilder().AppId(cfg.LarkAppID).Lang("zh_cn").Build()); err == nil && resp.Success() {
		botName = larkcore.StringValue(resp.Data.App.AppName)
		logf("bot name: %s", botName)
	} else if cfg.BotName != "" {
		botName = cfg.BotName
		logf("bot name from config: %s (app-info API not permitted)", botName)
	} else {
		logf("WARN: get bot name failed (group @ detection falls back to any-mention): err=%v", err)
	}

	go watchOutbox(ctx)
	go sweepLoop(ctx)

	handler := dispatcher.NewEventDispatcher("", "").OnP2MessageReceiveV1(onMessage)
	ws := larkws.NewClient(cfg.LarkAppID, cfg.LarkAppSecret,
		larkws.WithEventHandler(handler),
		larkws.WithLogLevel(larkcore.LogLevelInfo),
		larkws.WithLogger(stdLogger{}),
	)
	logf("starting Feishu long-connection…")
	if err := ws.Start(ctx); err != nil {
		logf("FATAL: ws start: %v", err)
		os.Exit(1)
	}
}

type stdLogger struct{}

func (stdLogger) Debug(ctx context.Context, args ...interface{}) { fmt.Println(append([]interface{}{"DEBUG"}, args...)...) }
func (stdLogger) Info(ctx context.Context, args ...interface{})  { fmt.Println(append([]interface{}{"INFO"}, args...)...) }
func (stdLogger) Warn(ctx context.Context, args ...interface{})  { fmt.Println(append([]interface{}{"WARN"}, args...)...) }
func (stdLogger) Error(ctx context.Context, args ...interface{}) { fmt.Println(append([]interface{}{"ERROR"}, args...)...) }
