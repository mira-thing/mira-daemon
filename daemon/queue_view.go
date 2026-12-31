package daemon

import (
	"context"
	"strings"
)

// cap for queueing an album or playlist, each track is its own command
const queueExpandMax = 50

// phones only send a short preview, below this many rows we fill in from the context
const queueExpandBelow = 20

type ApiRequestDataSkipToQueued struct {
	Uri string `json:"uri"`
	Uid string `json:"uid"`
}

// GET /player/queue: current, then user queued, then the rest
type QueueView struct {
	Current     *QueueEntry `json:"current"`
	ContextUri  string      `json:"context_uri,omitempty"`
	ContextName string      `json:"context_name,omitempty"`
	// the current track's position in the context, -1 when unknown or shuffled
	ContextIndex int          `json:"context_index"`
	Queued       []QueueEntry `json:"queued"`
	Next         []QueueEntry `json:"next"`
}

// splits upcoming into the user's queue and the rest. `fill` completes rows the device sent
// without metadata, desktop only names the first few
func buildQueueView(rs *RemoteState, fill func(tracks []QueueTrack)) *QueueView {
	v := &QueueView{Queued: []QueueEntry{}, Next: []QueueEntry{}, ContextIndex: -1}
	if rs == nil || rs.TrackUri == "" {
		return v
	}
	v.ContextUri, v.ContextName = rs.ContextUri, rs.ContextName
	if !rs.ShuffleContext {
		v.ContextIndex = rs.ContextIndex
	}
	cur := QueueEntry{QueueTrack: QueueTrack{
		Uri: rs.TrackUri, Name: rs.TrackName, Artist: rs.TrackArtist, Album: rs.TrackAlbum,
		ImageUrl: rs.TrackImageUrl,
	}, Uid: rs.CurrentUid}
	cur.TrackId = trackIdOf(rs.TrackUri)
	v.Current = &cur

	// copy so filling never touches the shared state
	tracks := make([]QueueTrack, len(rs.Queue))
	for i, e := range rs.Queue {
		tracks[i] = e.QueueTrack
	}
	if fill != nil {
		fill(tracks)
	}
	for i, e := range rs.Queue {
		e.QueueTrack = tracks[i]
		if e.Provider == "queue" {
			v.Queued = append(v.Queued, e)
		} else {
			v.Next = append(v.Next, e)
		}
	}
	return v
}

// fills rows from the resolver cache, fetching what's missing in one batch. rows already in
// flight are fetched too, the page won't refetch when they land
func (r *queueResolver) fillNow(tracks []QueueTrack) {
	if missing := r.fill(tracks, false); len(missing) > 0 {
		r.resolve(missing)
		r.fill(tracks, false)
	}
}

// the rest of the context when the device only sent a preview. only for an unshuffled context
// from a known position, and only if the fetched order matches every row the device sent
func expandQueueNext(rs *RemoteState, preview []QueueEntry, tracks []libraryTrack, offset int) []QueueEntry {
	if len(tracks) == 0 || offset != rs.ContextIndex {
		return nil
	}
	// the page starts at the current track; a mismatch means the index is stale
	if first := tracks[0]; first.Uri != rs.TrackUri || (first.Uid != "" && rs.CurrentUid != "" && first.Uid != rs.CurrentUid) {
		return nil
	}
	upcoming := make([]QueueEntry, 0, len(tracks))
	for _, t := range tracks[1:] {
		// players skip what cannot play, so the preview never shows it
		if !t.Playable {
			continue
		}
		row := QueueEntry{QueueTrack: QueueTrack{Uri: t.Uri, Name: t.Name, Artist: t.Artist, Album: t.Album, ImageUrl: t.ImageUrl},
			Uid: t.Uid, Provider: "context"}
		row.TrackId = trackIdOf(t.Uri)
		upcoming = append(upcoming, row)
	}
	var context, rest []QueueEntry
	for _, e := range preview {
		if e.Provider == "context" {
			context = append(context, e)
		} else {
			rest = append(rest, e)
		}
	}
	if len(context) > len(upcoming) {
		return nil
	}
	for i, e := range context {
		if e.Uri != upcoming[i].Uri {
			return nil
		}
	}
	// autoplay follows the end of the context
	out := append(upcoming, rest...)
	if len(out) > QueueViewLimit {
		out = out[:QueueViewLimit]
	}
	return out
}

func trackIdOf(uri string) string {
	if parts := strings.SplitN(uri, ":", 3); len(parts) == 3 {
		return parts[2]
	}
	return ""
}

// the queue view, filled in from the context when the device only sent a preview
func (p *AppPlayer) queueView(ctx context.Context, rs *RemoteState) *QueueView {
	v := buildQueueView(rs, p.queueResolver.fillNow)
	if rs == nil || rs.ShuffleContext || rs.ContextIndex < 0 || len(v.Next) >= queueExpandBelow || !canListContext(rs.listUri()) {
		return v
	}
	tracks, err := p.contextTracks(ctx, rs.listUri(), rs.ContextIndex, min(libraryMaxLimit, QueueViewLimit+1))
	if err != nil {
		p.app.log.WithError(err).Debugf("queue: could not list %s to fill the preview", rs.listUri())
		return v
	}
	if next := expandQueueNext(rs, v.Next, tracks, rs.ContextIndex); next != nil {
		v.Next = next
	}
	return v
}

// jumps the active device to an upcoming entry like the desktop queue does
func (p *AppPlayer) skipToQueued(ctx context.Context, d ApiRequestDataSkipToQueued) error {
	if !isQueueableUri(d.Uri) {
		return ErrBadRequest
	}
	return p.sendActiveDeviceCommand(ctx, queuedJumpCommand(p.state.remoteState, d, p.sess.Username()))
}

// skip_next for rows the device listed. rows filled in from the context aren't in its list,
// so those replay the context from that track like the playlist page does
func queuedJumpCommand(rs *RemoteState, d ApiRequestDataSkipToQueued, username string) connectCommand {
	if rs != nil && !deviceListed(rs, d) && canListContext(rs.listUri()) {
		return buildPlayCommand(ApiRequestDataPlay{Uri: rs.listUri(), SkipToUri: d.Uri, SkipToUid: d.Uid}, username)
	}
	return connectCommand{
		Endpoint: "skip_next",
		Track:    &connectQueueTrack{Uri: d.Uri, Uid: d.Uid},
	}
}

func deviceListed(rs *RemoteState, d ApiRequestDataSkipToQueued) bool {
	for _, e := range rs.Queue {
		if e.Uri == d.Uri && (d.Uid == "" || e.Uid == "" || e.Uid == d.Uid) {
			return true
		}
	}
	return false
}

func addToQueueCommand(uri string) connectCommand {
	return connectCommand{
		Endpoint: "add_to_queue",
		Track: &connectQueueTrack{
			Uri:      uri,
			Provider: "queue",
			Metadata: map[string]string{"is_queued": "true"},
		},
	}
}

// queues every playable track of an album, playlist or liked songs. add_to_queue only takes
// single tracks, so it's one command per track
func (p *AppPlayer) addListToQueue(ctx context.Context, target commandTarget, uri string) (any, error) {
	tracks, err := p.contextTracks(ctx, uri, 0, queueExpandMax)
	if err != nil {
		return nil, err
	}
	n := 0
	for _, t := range tracks {
		if !t.Playable {
			continue
		}
		if err := p.sendTo(ctx, target, addToQueueCommand(t.Uri)); err != nil {
			if n == 0 {
				return nil, err
			}
			p.app.log.WithError(err).Warnf("add_to_queue: queued %d of %d from %s", n, len(tracks), uri)
			break
		}
		n++
	}
	if n == 0 {
		return nil, ErrNotFound
	}
	return map[string]any{"queued": n}, nil
}
