package view

import (
	"context"
	"maps"
	"strings"

	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/wire"
)

// The task's states, as reported.
const (
	taskOK          = "ok"
	taskNotClaimed  = "not_claimed"
	taskNotRetained = "not_retained"
	taskInvalid     = "invalid"
)

// countTaskInvalid counts task records whose value did not hash to the run's task hash or did not parse.
const countTaskInvalid = "task_invalid"

// Task is a run's task as its host sent it: the message's text, cut at MaxLineText with Size its full size, and each
// input's name and size, never its bytes. Text and Files are empty unless State is ok.
type Task struct {
	State     string     `json:"state"`
	Text      string     `json:"text"`
	Size      int64      `json:"size"`
	Truncated bool       `json:"truncated"`
	Files     []TaskFile `json:"files"`
}

// TaskFile is one input: a raw or data part as the receiver delivers it, or an S3 input.
type TaskFile struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// Task reads run id's task record with one fetch at the offset its highest claim names, on the task topic it names: the
// value is the run's task when its SHA-256 is the run's task hash, and it is decoded under the key history, so a
// revoked host's task still shows. Nothing read is kept.
func (v *View) Task(ctx context.Context, id string) (Task, error) {
	v.mu.RLock()
	r, ok := v.m.runs[id]
	var hash, topic string
	var offset, limit int64
	claimed, found := false, false
	if ok {
		hash, limit = r.Hash, v.m.history.State.Pools[r.Pool].RecordLimit
		highest := int64(-1)
		for number, a := range r.Attempts {
			if a.TaskTopic == "" {
				continue
			}
			claimed = true
			if a.TaskTopic != Unknown && a.TaskOffset != nil && number > highest {
				highest, topic, offset, found = number, a.TaskTopic, *a.TaskOffset, true
			}
		}
	}
	// A pool whose state records no limit, or no longer records the pool, is bounded by the view's record cap.
	if limit <= 0 {
		limit = int64(v.m.caps.RecordBytes)
	}
	keys := maps.Clone(v.m.keys)
	v.mu.RUnlock()
	response := Task{Files: []TaskFile{}}
	switch {
	case !ok:
		return Task{}, errNotFound
	case !claimed:
		response.State = taskNotClaimed
		return response, nil
	case !found:
		response.State = taskNotRetained
		return response, nil
	}
	ranges, err := v.reader.ReadRanges(ctx, map[string]int64{topic: offset}, operator.Bounds{Records: 1, Bytes: limit})
	if err != nil {
		return Task{}, err
	}
	rng := ranges[topic]
	if rng.Err != nil || len(rng.Records) == 0 || rng.Records[0].Partition != 0 || rng.Records[0].Offset != offset {
		response.State = taskNotRetained
		return response, nil
	}
	record := rng.Records[0]
	var submission wire.Submission
	if string(record.Key) != id || int64(len(record.Value)) > limit || wire.TaskHash(record.Value) != hash || wire.ParseHistory(record.Timestamp)(record.Value, keys, &submission) != nil {
		v.mu.Lock()
		v.m.count(countTaskInvalid, 1)
		v.mu.Unlock()
		response.State = taskInvalid
		return response, nil
	}
	response.State = taskOK
	// Joined as the receiver joins them for the agent.
	var texts []string
	for _, part := range submission.Message.Parts {
		if part.Text != "" {
			texts = append(texts, part.Text)
		}
		if part.Raw != nil || part.Data != nil {
			response.Files = append(response.Files, TaskFile{Name: wire.InputName(part), Size: int64(len(part.Raw) + len(part.Data))})
		}
	}
	for _, input := range submission.Wherry.S3Inputs {
		response.Files = append(response.Files, TaskFile{Name: input.Name, Size: input.Size})
	}
	text := strings.Join(texts, "\n")
	response.Text, response.Size = text, int64(len(text))
	if len(text) > MaxLineText {
		response.Text, response.Truncated = wire.CutUTF8(text, MaxLineText), true
	}
	return response, nil
}
