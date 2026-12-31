package daemon

import (
	"encoding/json"
	"reflect"
	"testing"

	connectpb "github.com/devgianlu/go-librespot/proto/spotify/connectstate"
)

func TestProjectQueueEntries_SkipsDelimitersAndHidden(t *testing.T) {
	t.Parallel()
	tracks := []*connectpb.ProvidedTrack{
		{Uri: "spotify:track:q1", Uid: "a", Provider: "queue", Metadata: map[string]string{"title": "Queued"}},
		{Uri: "spotify:delimiter", Provider: "context"},
		{Uri: "spotify:track:h", Provider: "context", Metadata: map[string]string{"hidden": "true"}},
		{Uri: "spotify:episode:e1", Uid: "b", Provider: "context"},
		{Uri: "spotify:track:c2", Uid: "c", Provider: "autoplay"},
	}
	got := projectQueueEntries(tracks, 2)
	if len(got) != 2 {
		t.Fatalf("got %d entries, want the limit of 2: %+v", len(got), got)
	}
	if got[0].Uri != "spotify:track:q1" || got[0].Uid != "a" || got[0].Provider != "queue" || got[0].Name != "Queued" {
		t.Errorf("first = %+v", got[0])
	}
	if got[1].Uri != "spotify:episode:e1" || got[1].TrackId != "e1" {
		t.Errorf("second = %+v", got[1])
	}
}

func TestClusterToRemoteState_KeepsTheLongQueueAndCurrentUid(t *testing.T) {
	t.Parallel()
	c := baseCluster()
	c.PlayerState.Track.Uid = "now"
	c.PlayerState.NextTracks = make([]*connectpb.ProvidedTrack, QueueViewLimit+5)
	for i := range c.PlayerState.NextTracks {
		c.PlayerState.NextTracks[i] = &connectpb.ProvidedTrack{Uri: "spotify:track:next", Provider: "context"}
	}
	rs := clusterToRemoteState(c)
	if rs.CurrentUid != "now" {
		t.Errorf("CurrentUid = %q", rs.CurrentUid)
	}
	if len(rs.Queue) != QueueViewLimit || len(rs.NextTracks) != QueueLimit {
		t.Errorf("Queue %d (want %d), NextTracks %d (want %d)", len(rs.Queue), QueueViewLimit, len(rs.NextTracks), QueueLimit)
	}
}

func TestBuildQueueView(t *testing.T) {
	t.Parallel()
	rs := &RemoteState{
		TrackUri: "spotify:track:now", TrackName: "Now", CurrentUid: "u0",
		ContextUri: "spotify:playlist:p", ContextName: "Mix",
		Queue: []QueueEntry{
			{QueueTrack: QueueTrack{Uri: "spotify:track:q", Name: "Queued", Artist: "A"}, Provider: "queue"},
			{QueueTrack: QueueTrack{Uri: "spotify:track:bare"}, Uid: "u2", Provider: "context"},
		},
	}
	fill := func(tracks []QueueTrack) {
		for i := range tracks {
			if tracks[i].Uri == "spotify:track:bare" {
				tracks[i].Name, tracks[i].Artist = "Filled", "B"
			}
		}
	}
	v := buildQueueView(rs, fill)
	if v.Current == nil || v.Current.Uri != "spotify:track:now" || v.Current.Uid != "u0" || v.Current.TrackId != "now" {
		t.Errorf("current = %+v", v.Current)
	}
	if v.ContextName != "Mix" || len(v.Queued) != 1 || len(v.Next) != 1 {
		t.Fatalf("view = %+v", v)
	}
	if v.Queued[0].Name != "Queued" || v.Next[0].Name != "Filled" || v.Next[0].Artist != "B" || v.Next[0].Uid != "u2" {
		t.Errorf("queued = %+v, next = %+v", v.Queued[0], v.Next[0])
	}
	// the fill lands in the view, not the shared state
	if rs.Queue[1].Name != "" {
		t.Error("buildQueueView must not write through to the remote state")
	}
}

func TestQueueResolverFill_WithoutScheduleLeavesNothingPending(t *testing.T) {
	t.Parallel()
	r := newQueueResolver(nil, nil, nil)
	r.cache["spotify:track:a"] = resolvedQueueTrack{name: "A", artist: "X", album: "Y"}
	tracks := []QueueTrack{{Uri: "spotify:track:a"}, {Uri: "spotify:episode:e"}}
	r.fill(tracks, false)
	if tracks[0].Name != "A" || tracks[0].Album != "Y" {
		t.Errorf("cache not applied: %+v", tracks[0])
	}
	// an unresolvable uri left pending would never be fetched again
	if len(r.pending) != 0 {
		t.Errorf("pending = %v", r.pending)
	}
}

func TestQueueResolverFill_WithoutScheduleReturnsRowsInFlight(t *testing.T) {
	t.Parallel()
	r := newQueueResolver(nil, nil, nil)
	r.cache["spotify:track:a"] = resolvedQueueTrack{name: "A", artist: "X", album: "Y"}
	r.pending["spotify:track:b"] = struct{}{}
	tracks := []QueueTrack{{Uri: "spotify:track:a"}, {Uri: "spotify:track:b"}, {Uri: "spotify:track:c"}}
	// the loop's lookup for b may land after the page is built, so the page fetches it too
	if got := r.fill(tracks, false); !reflect.DeepEqual(got, []string{"spotify:track:b", "spotify:track:c"}) {
		t.Errorf("missing = %v", got)
	}
}

func TestBuildQueueView_NothingPlaying(t *testing.T) {
	t.Parallel()
	v := buildQueueView(nil, nil)
	b, _ := json.Marshal(v)
	if string(b) != `{"current":null,"context_index":-1,"queued":[],"next":[]}` {
		t.Errorf("got %s", b)
	}
}

func TestQueueCommands(t *testing.T) {
	t.Parallel()
	b, _ := json.Marshal(addToQueueCommand("spotify:track:x"))
	if string(b) != `{"endpoint":"add_to_queue","track":{"uri":"spotify:track:x","provider":"queue","metadata":{"is_queued":"true"}}}` {
		t.Errorf("add_to_queue = %s", b)
	}
	b, _ = json.Marshal(connectCommand{Endpoint: "skip_next", Track: &connectQueueTrack{Uri: "spotify:track:x", Uid: "u"}})
	if string(b) != `{"endpoint":"skip_next","track":{"uri":"spotify:track:x","uid":"u"}}` {
		t.Errorf("skip_next = %s", b)
	}
}

func TestQueuedJumpCommand(t *testing.T) {
	t.Parallel()
	rs := &RemoteState{ContextUri: "spotify:playlist:37i9dQZEVXcQ9COmYvdajy", Queue: []QueueEntry{
		{QueueTrack: QueueTrack{Uri: "spotify:track:listed"}, Uid: "u1", Provider: "context"},
	}}
	// the device listed it, so it can skip straight there
	cmd := queuedJumpCommand(rs, ApiRequestDataSkipToQueued{Uri: "spotify:track:listed", Uid: "u1"}, "me")
	if cmd.Endpoint != "skip_next" || cmd.Track.Uri != "spotify:track:listed" {
		t.Errorf("listed row = %+v", cmd)
	}
	// filled in from the context, the device has never seen it
	cmd = queuedJumpCommand(rs, ApiRequestDataSkipToQueued{Uri: "spotify:track:far", Uid: "u9"}, "me")
	if cmd.Endpoint != "play" || cmd.Context.Uri != "spotify:playlist:37i9dQZEVXcQ9COmYvdajy" ||
		cmd.Options.SkipTo != (connectSkipTo{TrackUri: "spotify:track:far", TrackUid: "u9"}) {
		t.Errorf("filled row = %+v", cmd)
	}
	// same track, another copy in the playlist
	cmd = queuedJumpCommand(rs, ApiRequestDataSkipToQueued{Uri: "spotify:track:listed", Uid: "u2"}, "me")
	if cmd.Endpoint != "play" {
		t.Errorf("other copy = %+v", cmd)
	}
	// nothing to replay, so skip_next is all there is
	cmd = queuedJumpCommand(&RemoteState{ContextUri: "spotify:station:s"}, ApiRequestDataSkipToQueued{Uri: "spotify:track:far"}, "me")
	if cmd.Endpoint != "skip_next" {
		t.Errorf("unlistable context = %+v", cmd)
	}
}

func TestClusterToRemoteState_ContextIndex(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		ix   *connectpb.ContextIndex
		want int
	}{
		{nil, -1},
		{&connectpb.ContextIndex{Track: 7}, 7},
		// a later page's index is not an offset into the whole list
		{&connectpb.ContextIndex{Page: 2, Track: 7}, -1},
	} {
		c := baseCluster()
		c.PlayerState.Index = tc.ix
		if got := clusterToRemoteState(c).ContextIndex; got != tc.want {
			t.Errorf("index %v: ContextIndex = %d, want %d", tc.ix, got, tc.want)
		}
	}
}

func TestExpandQueueNext(t *testing.T) {
	t.Parallel()
	rs := &RemoteState{TrackUri: "spotify:track:t0", CurrentUid: "u0", ContextIndex: 4}
	list := []libraryTrack{
		{Uri: "spotify:track:t0", Uid: "u0", Playable: true},
		{Uri: "spotify:track:t1", Uid: "u1", Name: "One", Playable: true},
		{Uri: "spotify:track:gone", Uid: "ux", Playable: false},
		{Uri: "spotify:track:t2", Uid: "u2", Name: "Two", Playable: true},
		{Uri: "spotify:track:t3", Uid: "u3", Playable: true},
	}
	ctxRow := func(uri string) QueueEntry {
		return QueueEntry{QueueTrack: QueueTrack{Uri: uri}, Provider: "context"}
	}
	uris := func(es []QueueEntry) []string {
		out := []string{}
		for _, e := range es {
			out = append(out, e.Uri)
		}
		return out
	}

	// two previewed, the rest fills in from the context, unplayable skipped
	got := expandQueueNext(rs, []QueueEntry{ctxRow("spotify:track:t1"), ctxRow("spotify:track:t2")}, list, 4)
	if !reflect.DeepEqual(uris(got), []string{"spotify:track:t1", "spotify:track:t2", "spotify:track:t3"}) {
		t.Errorf("expanded = %v", uris(got))
	}
	if got[1].Name != "Two" || got[1].Uid != "u2" || got[1].TrackId != "t2" || got[1].Provider != "context" {
		t.Errorf("row = %+v", got[1])
	}

	// autoplay rows stay after the end of the context
	auto := QueueEntry{QueueTrack: QueueTrack{Uri: "spotify:track:auto"}, Provider: "autoplay"}
	got = expandQueueNext(rs, []QueueEntry{ctxRow("spotify:track:t1"), auto}, list, 4)
	if last := got[len(got)-1]; last.Uri != "spotify:track:auto" {
		t.Errorf("autoplay should follow the context: %v", uris(got))
	}

	for name, tc := range map[string]struct {
		rs      *RemoteState
		preview []QueueEntry
		list    []libraryTrack
	}{
		"preview disagrees": {rs, []QueueEntry{ctxRow("spotify:track:t2")}, list},
		"stale index":       {&RemoteState{TrackUri: "spotify:track:t1", ContextIndex: 4}, nil, list},
		"other copy":        {&RemoteState{TrackUri: "spotify:track:t0", CurrentUid: "elsewhere", ContextIndex: 4}, nil, list},
		"offset mismatch":   {&RemoteState{TrackUri: "spotify:track:t0", ContextIndex: 3}, nil, list},
		"empty list":        {rs, nil, nil},
	} {
		if got := expandQueueNext(tc.rs, tc.preview, tc.list, 4); got != nil {
			t.Errorf("%s: expected no expansion, got %v", name, uris(got))
		}
	}
}

func TestCanListContext(t *testing.T) {
	t.Parallel()
	for uri, want := range map[string]bool{
		"spotify:playlist:37i9dQZF1DXcBWIGoYBM5M": true,
		"spotify:playlist:x":                      false,
		"spotify:album:x":                         true,
		"spotify:collection:tracks":               true,
		"spotify:user:someone:collection":         true,
		"spotify:artist:x":                        false,
		"spotify:station:track:x":                 false,
	} {
		if got := canListContext(uri); got != want {
			t.Errorf("canListContext(%q) = %v", uri, got)
		}
	}
}

func TestParseAlbum_TracksTakeTheAlbumArt(t *testing.T) {
	t.Parallel()
	data := []byte(`{"data":{"albumUnion":{"__typename":"Album",
		"coverArt":{"sources":[{"url":"big","width":640},{"url":"row","width":64}]},
		"tracksV2":{"totalCount":3,"items":[
			{"uid":"a1","track":{"uri":"spotify:track:t1","name":"One","artists":{"items":[{"profile":{"name":"A"}}]},
				"duration":{"totalMilliseconds":1000},"playability":{"playable":true}}},
			{"uid":"a2","track":{"uri":"spotify:track:t2","name":""}},
			{"uid":"a3","track":{"uri":"spotify:track:t3","name":"Three","playability":{"playable":false}}}]}}}}`)
	tracks, pg, err := parseAlbum(data)
	if err != nil {
		t.Fatal(err)
	}
	if pg.Total != 3 || pg.Raw != 3 || len(tracks) != 2 {
		t.Fatalf("page %+v, %d tracks", pg, len(tracks))
	}
	if got := tracks[0]; got.Uid != "a1" || got.Artist != "A" || got.ImageUrl != "row" || got.DurationMs != 1000 || !got.Playable {
		t.Errorf("first = %+v", got)
	}
	if tracks[1].Playable {
		t.Errorf("unplayable track came back playable")
	}

	if _, _, err := parseAlbum([]byte(`{"data":{"albumUnion":{"__typename":"NotFound"}}}`)); err != ErrNotFound {
		t.Errorf("missing album err = %v", err)
	}
}

func TestRemoteState_QueueStaysOutOfTheStatusFrame(t *testing.T) {
	t.Parallel()
	b, _ := json.Marshal(&RemoteState{CurrentUid: "u", ContextIndex: 3, Queue: []QueueEntry{{Provider: "context"}}})
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	if _, ok := m["Queue"]; ok {
		t.Errorf("Queue is in the frame")
	}
	if _, ok := m["ContextIndex"]; ok {
		t.Errorf("ContextIndex is in the frame")
	}
	if m["CurrentUid"] != "u" {
		t.Errorf("CurrentUid = %v", m["CurrentUid"])
	}
}

func likedStandInCluster() *connectpb.Cluster {
	c := baseCluster()
	c.PlayerState.ContextUri = "spotify:playlist:37i9dQZF1F5p3rmiWPIYgZ"
	c.PlayerState.ContextMetadata = map[string]string{
		"context_description":        "Liked Songs",
		"format_list_type":           "liked-songs",
		"liked_songs_collection_uri": "spotify:user:someuser:collection",
	}
	return c
}

func TestFoldLikedSongs_OwnStandInReadsAsTheCollection(t *testing.T) {
	t.Parallel()
	rs := clusterToRemoteState(likedStandInCluster())
	rs.foldLikedSongs("SomeUser")
	if rs.ContextUri != "spotify:user:someuser:collection" {
		t.Errorf("ContextUri = %q, want the collection", rs.ContextUri)
	}
	// the index counts in the stand-in, which drops unavailable tracks, so list from it
	if got := rs.listUri(); got != "spotify:playlist:37i9dQZF1F5p3rmiWPIYgZ" {
		t.Errorf("listUri = %q, want the stand-in playlist", got)
	}
}

func TestFoldLikedSongs_KeepsSomeoneElsesLikedSongs(t *testing.T) {
	t.Parallel()
	rs := clusterToRemoteState(likedStandInCluster())
	rs.foldLikedSongs("jamguest")
	if rs.ContextUri != "spotify:playlist:37i9dQZF1F5p3rmiWPIYgZ" {
		t.Errorf("a Jam host's Liked Songs was folded into ours: %q", rs.ContextUri)
	}
}

func TestFoldLikedSongs_LeavesOtherContextsAlone(t *testing.T) {
	t.Parallel()
	c := likedStandInCluster()
	c.PlayerState.ContextMetadata["format_list_type"] = "playlist"
	rs := clusterToRemoteState(c)
	rs.foldLikedSongs("someuser")
	if rs.ContextUri != "spotify:playlist:37i9dQZF1F5p3rmiWPIYgZ" {
		t.Errorf("ContextUri = %q, want it unchanged", rs.ContextUri)
	}
}
