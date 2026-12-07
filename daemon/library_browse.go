package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// albums, artists, podcasts and recents lists, plus one album, artist or show

// rotated by the scraper like the rest
const (
	pfQueryArtistOverviewHash  = "eafb1620d783ece118e72fbfede2b0064483e029d3c1aafafa1c2de0e25a89e7"
	pfQueryPodcastEpisodesHash = "3539d746cf882f3909660de40b4ef472b3f5893a0761d617c282541de5d412c5"
	pfRecentsHash              = "94be830be40f0f3759ef83a4ea6e4dd1bef1f6108f7502c11ee1fa7fb1bb1658"
)

// web player play history, fetched like a list
const recentsUri = "spotify:list:recents:page"

// browse kind -> libraryV3 filter
var libraryBrowseFilters = map[string]string{
	"albums":   "Albums",
	"artists":  "Artists",
	"podcasts": "Podcasts & Shows",
}

type ApiRequestDataLibraryBrowse struct {
	// albums, artists, podcasts or recents for a list; album, artist or show for one entity
	Kind   string
	Uri    string
	Offset int
	Limit  int
}

// ApiResponseLibraryItem is one row of a library list
type ApiResponseLibraryItem struct {
	Uri      string `json:"uri"`
	Type     string `json:"type"`
	Name     string `json:"name"`
	Subtitle string `json:"subtitle"`
	ImageUrl string `json:"image_url"`
}

type ApiResponseLibraryItems struct {
	Items      []ApiResponseLibraryItem `json:"items"`
	Total      int                      `json:"total"`
	NextOffset *int                     `json:"next_offset"`
}

// ApiResponseLibraryContents is one album, artist or show with a page of tracks
type ApiResponseLibraryContents struct {
	Uri        string         `json:"uri"`
	Type       string         `json:"type"`
	Name       string         `json:"name"`
	Subtitle   string         `json:"subtitle"`
	ImageUrl   string         `json:"image_url"`
	Tracks     []libraryTrack `json:"tracks"`
	Total      int            `json:"total"`
	NextOffset *int           `json:"next_offset"`
	// artists only, shown under top tracks
	Releases []ApiResponseLibraryItem `json:"releases,omitempty"`
}

// recentTrack is a played track and the album or show to play it from
type recentTrack struct {
	libraryTrack
	ContextUri string `json:"context_uri,omitempty"`
}

type ApiResponseLibraryRecents struct {
	Tracks     []recentTrack `json:"tracks"`
	Total      int           `json:"total"`
	NextOffset *int          `json:"next_offset"`
}

func (s *ConcreteApiServer) registerLibraryBrowseRoutes(m *http.ServeMux) {
	list := func(kind string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			offset, limit, err := parseLibraryPaging(r.URL.Query())
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			s.handleRequest(ApiRequest{Type: ApiRequestTypeLibraryBrowse, Data: ApiRequestDataLibraryBrowse{
				Kind: kind, Offset: offset, Limit: limit,
			}}, w)
		}
	}
	one := func(kind, prefix string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			uri := q.Get("uri")
			if !spotifyIdUri(uri, prefix) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			offset, limit, err := parseLibraryPaging(q)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			s.handleRequest(ApiRequest{Type: ApiRequestTypeLibraryBrowse, Data: ApiRequestDataLibraryBrowse{
				Kind: kind, Uri: uri, Offset: offset, Limit: limit,
			}}, w)
		}
	}
	m.HandleFunc("GET /library/albums", list("albums"))
	m.HandleFunc("GET /library/artists", list("artists"))
	m.HandleFunc("GET /library/podcasts", list("podcasts"))
	m.HandleFunc("GET /library/recents", list("recents"))
	m.HandleFunc("GET /library/album", one("album", "spotify:album:"))
	m.HandleFunc("GET /library/artist", one("artist", "spotify:artist:"))
	m.HandleFunc("GET /library/show", one("show", "spotify:show:"))
}

// prefix + 22 char base62 id, nothing else reaches pathfinder
func spotifyIdUri(uri, prefix string) bool {
	id, ok := strings.CutPrefix(uri, prefix)
	if !ok || len(id) != 22 {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}

func (p *AppPlayer) libraryBrowse(ctx context.Context, d ApiRequestDataLibraryBrowse) (any, error) {
	key := browseCacheKey(d)
	if v, ok := p.browseCache.get(key); ok {
		return v, nil
	}
	v, err := p.fetchLibraryBrowse(ctx, d)
	if err != nil {
		return nil, err
	}
	p.browseCache.put(key, v, browseTTL(d.Kind))
	return v, nil
}

func (p *AppPlayer) fetchLibraryBrowse(ctx context.Context, d ApiRequestDataLibraryBrowse) (any, error) {
	if filter, ok := libraryBrowseFilters[d.Kind]; ok {
		return p.libraryBrowseList(ctx, filter, d)
	}
	var (
		body  []byte
		parse func([]byte, int) (any, error)
	)
	switch d.Kind {
	case "recents":
		body = p.pfBody("recents", map[string]any{"uris": []string{recentsUri}, "offset": d.Offset, "limit": d.Limit})
		parse = parseRecents
	case "album":
		body = p.pfBody("getAlbum", map[string]any{"uri": d.Uri, "locale": "", "offset": d.Offset, "limit": d.Limit})
		parse = parseAlbumContents
	case "artist":
		// the overview is one page: top tracks and popular releases
		if d.Offset > 0 {
			return &ApiResponseLibraryContents{Uri: d.Uri, Type: "artist", Tracks: []libraryTrack{}}, nil
		}
		body = p.pfBody("queryArtistOverview", map[string]any{"uri": d.Uri, "locale": "", "includePrerelease": true})
		parse = func(b []byte, _ int) (any, error) { return parseArtistContents(b) }
	case "show":
		body = p.pfBody("queryPodcastEpisodes", map[string]any{"uri": d.Uri, "offset": d.Offset, "limit": d.Limit})
		parse = parseShowContents
	default:
		return nil, ErrBadRequest
	}
	var data []byte
	err := p.libraryQuery(func(force bool) (err error) {
		data, err = p.pathfinderQueryEx(ctx, body, force)
		return err
	})
	if err != nil {
		return nil, err
	}
	return parse(data, d.Offset)
}

func (p *AppPlayer) libraryBrowseList(ctx context.Context, filter string, d ApiRequestDataLibraryBrowse) (*ApiResponseLibraryItems, error) {
	var (
		entries []libraryEntry
		pg      pfPage
	)
	err := p.libraryQuery(func(force bool) (err error) {
		entries, pg, err = p.libraryV3Entries(ctx, filter, d.Offset, d.Limit, force)
		return err
	})
	if err != nil {
		return nil, err
	}
	resp := &ApiResponseLibraryItems{Items: []ApiResponseLibraryItem{}, Total: pg.Total, NextOffset: nextOffset(d.Offset, pg)}
	for _, e := range entries {
		if it, ok := libraryItemOf(e); ok {
			resp.Items = append(resp.Items, it)
		}
	}
	return resp, nil
}

// a libraryV3 entry as a row
func libraryItemOf(e libraryEntry) (ApiResponseLibraryItem, bool) {
	it := ApiResponseLibraryItem{Uri: e.Uri, Name: e.Name, ImageUrl: e.ImageUrl}
	switch {
	case strings.HasPrefix(e.Uri, "spotify:album:"):
		it.Type, it.Subtitle = "album", e.firstArtist
	case strings.HasPrefix(e.Uri, "spotify:artist:"):
		it.Type, it.Subtitle = "artist", "Artist"
	case strings.HasPrefix(e.Uri, "spotify:show:"):
		it.Type, it.Subtitle = "show", e.publisher
	default:
		// folders, Your Episodes etc have no page yet
		return it, false
	}
	return it, true
}

// a gone or unreadable entity: NotFound, or GenericError for a bad id
func missingUnion(typename string) bool {
	return typename == "" || typename == "NotFound" || strings.HasSuffix(typename, "Error")
}

func joinedArtists(a pfArtists) string {
	return strings.Join(a.names(), ", ")
}

func parseAlbumContents(data []byte, offset int) (any, error) {
	var r struct {
		Data struct {
			AlbumUnion struct {
				Typename string    `json:"__typename"`
				Uri      string    `json:"uri"`
				Name     string    `json:"name"`
				Artists  pfArtists `json:"artists"`
				CoverArt pfImage   `json:"coverArt"`
			} `json:"albumUnion"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	al := r.Data.AlbumUnion
	if missingUnion(al.Typename) {
		return nil, ErrNotFound
	}
	tracks, pg, err := parseAlbum(data)
	if err != nil {
		return nil, err
	}
	return &ApiResponseLibraryContents{
		Uri:        al.Uri,
		Type:       "album",
		Name:       al.Name,
		Subtitle:   joinedArtists(al.Artists),
		ImageUrl:   pickImage(al.CoverArt.Sources, playlistTileImagePx),
		Tracks:     orEmpty(tracks),
		Total:      pg.Total,
		NextOffset: nextOffset(offset, pg),
	}, nil
}

func parseArtistContents(data []byte) (*ApiResponseLibraryContents, error) {
	var r struct {
		Data struct {
			ArtistUnion struct {
				Typename string `json:"__typename"`
				Uri      string `json:"uri"`
				Profile  struct {
					Name string `json:"name"`
				} `json:"profile"`
				Visuals struct {
					AvatarImage pfImage `json:"avatarImage"`
				} `json:"visuals"`
				Discography struct {
					TopTracks struct {
						Items []struct {
							Uid   string      `json:"uid"`
							Track pfTrackData `json:"track"`
						} `json:"items"`
					} `json:"topTracks"`
					PopularReleasesAlbums struct {
						Items []struct {
							Uri      string  `json:"uri"`
							Name     string  `json:"name"`
							Type     string  `json:"type"`
							CoverArt pfImage `json:"coverArt"`
						} `json:"items"`
					} `json:"popularReleasesAlbums"`
				} `json:"discography"`
			} `json:"artistUnion"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	ar := r.Data.ArtistUnion
	if missingUnion(ar.Typename) {
		return nil, ErrNotFound
	}
	c := &ApiResponseLibraryContents{
		Uri:      ar.Uri,
		Type:     "artist",
		Name:     ar.Profile.Name,
		Subtitle: "Popular",
		ImageUrl: pickImage(ar.Visuals.AvatarImage.Sources, playlistTileImagePx),
		Tracks:   []libraryTrack{},
	}
	for _, it := range ar.Discography.TopTracks.Items {
		if it.Track.Name != "" {
			c.Tracks = append(c.Tracks, newLibraryTrack(it.Track, "", it.Uid))
		}
	}
	c.Total = len(c.Tracks)
	for _, rel := range ar.Discography.PopularReleasesAlbums.Items {
		if rel.Uri == "" || rel.Name == "" {
			continue
		}
		c.Releases = append(c.Releases, ApiResponseLibraryItem{
			Uri:      rel.Uri,
			Type:     "album",
			Name:     rel.Name,
			Subtitle: releaseLabel(rel.Type),
			ImageUrl: pickImage(rel.CoverArt.Sources, playlistTileImagePx),
		})
	}
	return c, nil
}

// ALBUM/SINGLE/EP/COMPILATION as the line under a release
func releaseLabel(t string) string {
	switch t {
	case "EP":
		return "EP"
	case "":
		return "Album"
	}
	return strings.ToUpper(t[:1]) + strings.ToLower(t[1:])
}

// the episode shape inside a show
type pfEpisodeData struct {
	Uri      string  `json:"uri"`
	Name     string  `json:"name"`
	CoverArt pfImage `json:"coverArt"`
	Duration struct {
		TotalMilliseconds int `json:"totalMilliseconds"`
	} `json:"duration"`
	Playability struct {
		Playable bool `json:"playable"`
	} `json:"playability"`
}

func parseShowContents(data []byte, offset int) (any, error) {
	var r struct {
		Data struct {
			PodcastUnionV2 struct {
				Typename  string `json:"__typename"`
				Uri       string `json:"uri"`
				Name      string `json:"name"`
				Publisher struct {
					Name string `json:"name"`
				} `json:"publisher"`
				CoverArt   pfImage `json:"coverArt"`
				EpisodesV2 struct {
					TotalCount int `json:"totalCount"`
					Items      []struct {
						Uid    string `json:"uid"`
						Entity struct {
							Uri  string        `json:"_uri"`
							Data pfEpisodeData `json:"data"`
						} `json:"entity"`
					} `json:"items"`
				} `json:"episodesV2"`
			} `json:"podcastUnionV2"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	sh := r.Data.PodcastUnionV2
	if missingUnion(sh.Typename) {
		return nil, ErrNotFound
	}
	c := &ApiResponseLibraryContents{
		Uri:      sh.Uri,
		Type:     "show",
		Name:     sh.Name,
		Subtitle: sh.Publisher.Name,
		ImageUrl: pickImage(sh.CoverArt.Sources, playlistTileImagePx),
		Tracks:   []libraryTrack{},
		Total:    sh.EpisodesV2.TotalCount,
	}
	for _, it := range sh.EpisodesV2.Items {
		ep := it.Entity.Data
		uri := ep.Uri
		if uri == "" {
			uri = it.Entity.Uri
		}
		if uri == "" || ep.Name == "" {
			continue
		}
		c.Tracks = append(c.Tracks, libraryTrack{
			Uri:        uri,
			Uid:        it.Uid,
			Name:       ep.Name,
			Artist:     sh.Name,
			ImageUrl:   pickImage(ep.CoverArt.Sources, trackRowImagePx),
			DurationMs: ep.Duration.TotalMilliseconds,
			Playable:   ep.Playability.Playable,
		})
	}
	// some shows only carry art on their episodes
	if c.ImageUrl == "" && len(sh.EpisodesV2.Items) > 0 {
		c.ImageUrl = pickImage(sh.EpisodesV2.Items[0].Entity.Data.CoverArt.Sources, playlistTileImagePx)
	}
	c.NextOffset = nextOffset(offset, pfPage{Total: c.Total, Raw: len(sh.EpisodesV2.Items)})
	return c, nil
}

// play history, each row pointing at where to play it from
func parseRecents(data []byte, offset int) (any, error) {
	var r struct {
		Data struct {
			Lists []struct {
				Items struct {
					TotalCount int `json:"totalCount"`
					Items      []struct {
						Entity *struct {
							Uri  string `json:"_uri"`
							Data *struct {
								IdentityTrait struct {
									Name         string `json:"name"`
									Contributors struct {
										Items []struct {
											Name string `json:"name"`
										} `json:"items"`
									} `json:"contributors"`
									ContentHierarchyParent *struct {
										Uri string `json:"uri"`
									} `json:"contentHierarchyParent"`
								} `json:"identityTrait"`
								ConsumptionExperienceTrait struct {
									Duration struct {
										Seconds int `json:"seconds"`
									} `json:"duration"`
								} `json:"consumptionExperienceTrait"`
								VisualIdentityTrait struct {
									SquareCoverImage struct {
										Image struct {
											Data struct {
												Sources []struct {
													Url      string `json:"url"`
													MaxWidth int    `json:"maxWidth"`
												} `json:"sources"`
											} `json:"data"`
										} `json:"image"`
									} `json:"squareCoverImage"`
								} `json:"visualIdentityTrait"`
							} `json:"data"`
						} `json:"entity"`
					} `json:"items"`
				} `json:"items"`
			} `json:"lists"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	resp := &ApiResponseLibraryRecents{Tracks: []recentTrack{}}
	if len(r.Data.Lists) == 0 {
		return resp, nil
	}
	list := r.Data.Lists[0].Items
	resp.Total = list.TotalCount
	for _, it := range list.Items {
		if it.Entity == nil || it.Entity.Data == nil || !isQueueableUri(it.Entity.Uri) {
			continue
		}
		d := it.Entity.Data
		if d.IdentityTrait.Name == "" {
			continue
		}
		names := make([]string, 0, len(d.IdentityTrait.Contributors.Items))
		for _, n := range d.IdentityTrait.Contributors.Items {
			names = append(names, n.Name)
		}
		var srcs []pfImageSource
		for _, s := range d.VisualIdentityTrait.SquareCoverImage.Image.Data.Sources {
			srcs = append(srcs, pfImageSource{Url: s.Url, Width: s.MaxWidth})
		}
		t := recentTrack{libraryTrack: libraryTrack{
			Uri:        it.Entity.Uri,
			Name:       d.IdentityTrait.Name,
			Artist:     strings.Join(names, ", "),
			ImageUrl:   pickImage(srcs, trackRowImagePx),
			DurationMs: d.ConsumptionExperienceTrait.Duration.Seconds * 1000,
			// it played, so it's playable
			Playable: true,
		}}
		if parent := d.IdentityTrait.ContentHierarchyParent; parent != nil {
			t.ContextUri = parent.Uri
		}
		resp.Tracks = append(resp.Tracks, t)
	}
	resp.NextOffset = nextOffset(offset, pfPage{Total: resp.Total, Raw: len(list.Items)})
	return resp, nil
}

func orEmpty(ts []libraryTrack) []libraryTrack {
	if ts == nil {
		return []libraryTrack{}
	}
	return ts
}

// short cache in front of pathfinder so reopening a page is instant

const browseCacheMax = 64

type browseCacheEntry struct {
	value   any
	expires time.Time
}

type browseCache struct {
	mu      sync.Mutex
	entries map[string]browseCacheEntry
}

func newBrowseCache() *browseCache {
	return &browseCache{entries: map[string]browseCacheEntry{}}
}

func (c *browseCache) get(key string) (any, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || time.Now().After(e.expires) {
		delete(c.entries, key)
		return nil, false
	}
	return e.value, true
}

func (c *browseCache) put(key string, value any, ttl time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= browseCacheMax {
		// drop whatever expires first, sweeping 64 is cheap
		var oldest string
		for k, e := range c.entries {
			if oldest == "" || e.expires.Before(c.entries[oldest].expires) {
				oldest = k
			}
		}
		delete(c.entries, oldest)
	}
	c.entries[key] = browseCacheEntry{value: value, expires: time.Now().Add(ttl)}
}

func browseCacheKey(d ApiRequestDataLibraryBrowse) string {
	return strings.Join([]string{d.Kind, d.Uri, strconv.Itoa(d.Offset), strconv.Itoa(d.Limit)}, "|")
}

// history changes every song, the rest barely moves
func browseTTL(kind string) time.Duration {
	if kind == "recents" {
		return 30 * time.Second
	}
	return 5 * time.Minute
}
