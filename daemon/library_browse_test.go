package daemon

import (
	"errors"
	"testing"
	"time"
)

func TestLibraryV3_ArtistsAlbumsAndShowsBecomeRows(t *testing.T) {
	t.Parallel()
	data := []byte(`{"data":{"me":{"libraryV3":{"totalCount":4,"items":[
		{"item":{"_uri":"spotify:artist:0000000000000000000001","data":{"__typename":"Artist","uri":"spotify:artist:0000000000000000000001",
			"profile":{"name":"Linkin Park"},"visuals":{"avatarImage":{"sources":[{"url":"https://i/avatar","width":320}]}}}}},
		{"item":{"data":{"__typename":"Album","uri":"spotify:album:0000000000000000000002","name":"marroW",
			"artists":{"items":[{"profile":{"name":"brakence"}}]},"coverArt":{"sources":[{"url":"https://i/cover","width":300}]}}}},
		{"item":{"data":{"__typename":"Podcast","uri":"spotify:show:0000000000000000000003","name":"Rotten Mango",
			"publisher":{"name":"Stephanie Soo"},"coverArt":{"sources":[{"url":"https://i/show","width":300}]}}}},
		{"item":{"data":{"__typename":"Folder","uri":"spotify:user:x:folder:abc","name":"A folder"}}}
	]}}}}`)
	entries, pg, err := parseLibraryV3(data)
	if err != nil {
		t.Fatal(err)
	}
	if pg.Raw != 4 {
		t.Errorf("raw = %d, want 4", pg.Raw)
	}
	var rows []ApiResponseLibraryItem
	for _, e := range entries {
		if it, ok := libraryItemOf(e); ok {
			rows = append(rows, it)
		}
	}
	want := []ApiResponseLibraryItem{
		{Uri: "spotify:artist:0000000000000000000001", Type: "artist", Name: "Linkin Park", Subtitle: "Artist", ImageUrl: "https://i/avatar"},
		{Uri: "spotify:album:0000000000000000000002", Type: "album", Name: "marroW", Subtitle: "brakence", ImageUrl: "https://i/cover"},
		{Uri: "spotify:show:0000000000000000000003", Type: "show", Name: "Rotten Mango", Subtitle: "Stephanie Soo", ImageUrl: "https://i/show"},
	}
	if len(rows) != len(want) {
		t.Fatalf("rows = %+v, want %+v (the folder has no page yet)", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, rows[i], want[i])
		}
	}
}

func TestParseAlbumContents_HeaderAndTracksWithTheAlbumArt(t *testing.T) {
	t.Parallel()
	data := []byte(`{"data":{"albumUnion":{"__typename":"Album","uri":"spotify:album:0000000000000000000002","name":"marroW",
		"artists":{"items":[{"profile":{"name":"brakence"}},{"profile":{"name":"guest"}}]},
		"coverArt":{"sources":[{"url":"https://i/cover","width":300}]},
		"tracksV2":{"totalCount":12,"items":[{"uid":"u1","track":{"uri":"spotify:track:a","name":"one",
			"artists":{"items":[{"profile":{"name":"brakence"}}]},"duration":{"totalMilliseconds":1000},"playability":{"playable":true}}}]}}}}`)
	v, err := parseAlbumContents(data, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := v.(*ApiResponseLibraryContents)
	if c.Type != "album" || c.Name != "marroW" || c.Subtitle != "brakence, guest" || c.ImageUrl != "https://i/cover" {
		t.Errorf("header = %+v", c)
	}
	if len(c.Tracks) != 1 || c.Tracks[0].Uid != "u1" || c.Tracks[0].ImageUrl != "https://i/cover" {
		t.Errorf("tracks = %+v, want one with its uid and the album's art", c.Tracks)
	}
	if c.Total != 12 || c.NextOffset == nil || *c.NextOffset != 1 {
		t.Errorf("paging = total %d next %v, want 12 and 1", c.Total, c.NextOffset)
	}
}

func TestParseArtistContents_TopTracksThenReleases(t *testing.T) {
	t.Parallel()
	data := []byte(`{"data":{"artistUnion":{"__typename":"Artist","uri":"spotify:artist:0000000000000000000001",
		"profile":{"name":"Linkin Park"},"visuals":{"avatarImage":{"sources":[{"url":"https://i/avatar","width":320}]}},
		"discography":{
			"topTracks":{"items":[{"uid":"t1","track":{"uri":"spotify:track:end","name":"In the End",
				"artists":{"items":[{"profile":{"name":"Linkin Park"}}]},"duration":{"totalMilliseconds":216800},"playability":{"playable":true}}}]},
			"popularReleasesAlbums":{"items":[
				{"uri":"spotify:album:0000000000000000000009","name":"From Zero","type":"ALBUM","coverArt":{"sources":[{"url":"https://i/fz","width":300}]}},
				{"uri":"spotify:album:0000000000000000000008","name":"Lost","type":"SINGLE"},
				{"uri":"","name":"no uri"}]}}}}}`)
	c, err := parseArtistContents(data)
	if err != nil {
		t.Fatal(err)
	}
	if c.Name != "Linkin Park" || c.ImageUrl != "https://i/avatar" || len(c.Tracks) != 1 || c.Tracks[0].Uid != "t1" {
		t.Errorf("artist = %+v", c)
	}
	if len(c.Releases) != 2 || c.Releases[0].Subtitle != "Album" || c.Releases[1].Subtitle != "Single" {
		t.Errorf("releases = %+v", c.Releases)
	}
}

func TestParseShowContents_EpisodesPage(t *testing.T) {
	t.Parallel()
	data := []byte(`{"data":{"podcastUnionV2":{"__typename":"Podcast","uri":"spotify:show:0000000000000000000003","name":"Rotten Mango",
		"episodesV2":{"totalCount":577,"items":[{"uid":"e1","entity":{"_uri":"spotify:episode:x","data":{"name":"Ep one",
			"coverArt":{"sources":[{"url":"https://i/ep","width":64}]},"duration":{"totalMilliseconds":3926491},"playability":{"playable":true}}}}]}}}}`)
	v, err := parseShowContents(data, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := v.(*ApiResponseLibraryContents)
	if len(c.Tracks) != 1 {
		t.Fatalf("episodes = %+v", c.Tracks)
	}
	ep := c.Tracks[0]
	if ep.Uri != "spotify:episode:x" || ep.Artist != "Rotten Mango" || ep.DurationMs != 3926491 || ep.Uid != "e1" {
		t.Errorf("episode = %+v", ep)
	}
	// the show's own art is missing here, so it borrows the newest episode's
	if c.ImageUrl != "https://i/ep" || c.Total != 577 || c.NextOffset == nil || *c.NextOffset != 1 {
		t.Errorf("show = %+v next %v", c, c.NextOffset)
	}

	data = []byte(`{"data":{"podcastUnionV2":{"__typename":"Podcast","uri":"spotify:show:0000000000000000000003","name":"Rotten Mango",
		"episodesV2":{"totalCount":577,"items":[{"uid":"e1","entity":{"_uri":"spotify:episode:x","data":{"name":"Ep one",
			"coverArt":{"sources":[{"url":"https://i/ep","width":64}]},"playability":{"playable":true},
			"podcastV2":{"data":{"__typename":"Podcast","coverArt":{"sources":[{"url":"https://i/show","width":300}]}}}}}}]}}}}`)
	v, err = parseShowContents(data, 0)
	if err != nil {
		t.Fatal(err)
	}
	if c := v.(*ApiResponseLibraryContents); c.ImageUrl != "https://i/show" {
		t.Errorf("show art = %q", c.ImageUrl)
	}
}

func TestParseRecents_EachTrackPlaysFromItsAlbum(t *testing.T) {
	t.Parallel()
	data := []byte(`{"data":{"lists":[{"items":{"totalCount":2971,"items":[
		{"entity":{"_uri":"spotify:track:p","data":{"identityTrait":{"name":"Pain 1993","contributors":{"items":[{"name":"Drake"},{"name":"Playboi Carti"}]},
			"contentHierarchyParent":{"uri":"spotify:album:scorpion"}},"consumptionExperienceTrait":{"duration":{"seconds":200}},
			"visualIdentityTrait":{"squareCoverImage":{"image":{"data":{"sources":[{"url":"https://i/p","maxWidth":64}]}}}}}}},
		{"entity":{"_uri":"spotify:playlist:notatrack","data":{"identityTrait":{"name":"skip me"}}}},
		{"entity":null}
	]}}]}}`)
	v, err := parseRecents(data, 0)
	if err != nil {
		t.Fatal(err)
	}
	r := v.(*ApiResponseLibraryRecents)
	if len(r.Tracks) != 1 {
		t.Fatalf("tracks = %+v, want only the track", r.Tracks)
	}
	tr := r.Tracks[0]
	if tr.Artist != "Drake, Playboi Carti" || tr.ContextUri != "spotify:album:scorpion" || tr.DurationMs != 200000 || tr.ImageUrl != "https://i/p" {
		t.Errorf("recent = %+v", tr)
	}
	if r.Total != 2971 || r.NextOffset == nil || *r.NextOffset != 3 {
		t.Errorf("paging = %d / %v", r.Total, r.NextOffset)
	}
}

func TestLibraryBrowse_GoneEntitiesAreNotFound(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"album":  `{"data":{"albumUnion":{"__typename":"NotFound"}}}`,
		"artist": `{"data":{"artistUnion":{"__typename":"GenericError"}}}`,
		"show":   `{"data":{"podcastUnionV2":{"__typename":"NotFound"}}}`,
	} {
		var err error
		switch name {
		case "album":
			_, err = parseAlbumContents([]byte(body), 0)
		case "artist":
			_, err = parseArtistContents([]byte(body))
		case "show":
			_, err = parseShowContents([]byte(body), 0)
		}
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("%s: err = %v, want ErrNotFound", name, err)
		}
	}
}

func TestSpotifyIdUri_OnlyTheKindAskedFor(t *testing.T) {
	t.Parallel()
	ok := "spotify:album:0000000000000000000002"
	if !spotifyIdUri(ok, "spotify:album:") {
		t.Errorf("%s rejected", ok)
	}
	for _, bad := range []string{"spotify:artist:0000000000000000000002", "spotify:album:short", "spotify:album:00000000000000000000-2", ""} {
		if spotifyIdUri(bad, "spotify:album:") {
			t.Errorf("%q accepted as an album", bad)
		}
	}
}

func TestBrowseCache_ExpiresAndStaysSmall(t *testing.T) {
	t.Parallel()
	c := newBrowseCache()
	c.put("a", 1, time.Minute)
	if v, ok := c.get("a"); !ok || v != 1 {
		t.Fatalf("get = %v %v", v, ok)
	}
	c.put("old", 2, -time.Second)
	if _, ok := c.get("old"); ok {
		t.Error("an expired entry came back")
	}
	for i := 0; i < browseCacheMax+10; i++ {
		c.put(browseCacheKey(ApiRequestDataLibraryBrowse{Kind: "album", Offset: i}), i, time.Minute)
	}
	if n := len(c.entries); n > browseCacheMax {
		t.Errorf("cache holds %d, want at most %d", n, browseCacheMax)
	}
	if browseTTL("recents") >= browseTTL("album") {
		t.Error("history should lapse sooner than an album")
	}
}
