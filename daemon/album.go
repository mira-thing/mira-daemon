package daemon

import (
	"context"
	"encoding/json"
	"strings"
)

// getAlbum hash, rotated by the scraper like the rest
const pfGetAlbumHash = "0b6ce3511e1b02e4a40fa95440f992acbe85080eb308af9194322d708fc1914f"

// parseAlbum reads getAlbum's tracks, which carry no art so they take the album's
func parseAlbum(data []byte) ([]libraryTrack, pfPage, error) {
	var r struct {
		Data struct {
			AlbumUnion struct {
				Typename string  `json:"__typename"`
				CoverArt pfImage `json:"coverArt"`
				TracksV2 struct {
					TotalCount int `json:"totalCount"`
					Items      []struct {
						Uid   string      `json:"uid"`
						Track pfTrackData `json:"track"`
					} `json:"items"`
				} `json:"tracksV2"`
			} `json:"albumUnion"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, pfPage{}, err
	}
	al := r.Data.AlbumUnion
	if al.Typename != "Album" {
		return nil, pfPage{}, ErrNotFound
	}
	cover := pickImage(al.CoverArt.Sources, trackRowImagePx)
	var out []libraryTrack
	for _, it := range al.TracksV2.Items {
		if it.Track.Name == "" {
			continue
		}
		t := newLibraryTrack(it.Track, "", it.Uid)
		if t.ImageUrl == "" {
			t.ImageUrl = cover
		}
		out = append(out, t)
	}
	return out, pfPage{Total: al.TracksV2.TotalCount, Raw: len(al.TracksV2.Items)}, nil
}

func (p *AppPlayer) fetchAlbum(ctx context.Context, uri string, offset, limit int) ([]libraryTrack, pfPage, error) {
	body := p.pfBody("getAlbum", map[string]any{"uri": uri, "locale": "", "offset": offset, "limit": limit})
	data, err := p.pathfinderQuery(ctx, body)
	if err != nil {
		return nil, pfPage{}, err
	}
	return parseAlbum(data)
}

// canListContext reports whether contextTracks can list uri
func canListContext(uri string) bool {
	return playlistUriRe.MatchString(uri) || strings.HasPrefix(uri, "spotify:album:") || isLibraryCollectionUri(uri)
}

// contextTracks lists a page of a playlist, an album or Liked Songs, in play order
func (p *AppPlayer) contextTracks(ctx context.Context, uri string, offset, limit int) ([]libraryTrack, error) {
	var (
		tracks []libraryTrack
		err    error
	)
	switch {
	case strings.HasPrefix(uri, "spotify:album:"):
		tracks, _, err = p.fetchAlbum(ctx, uri, offset, limit)
	case isLibraryCollectionUri(uri):
		var pg *ApiResponseLibraryPlaylistPage
		if pg, err = p.likedSongsPage(ctx, ApiRequestDataLibraryPage{Uri: uri, Offset: offset, Limit: limit}); err == nil {
			tracks = pg.Tracks
		}
	case playlistUriRe.MatchString(uri):
		err = p.libraryQuery(func(force bool) (err error) {
			_, tracks, _, err = p.fetchPlaylist(ctx, uri, offset, limit, force)
			return err
		})
	default:
		return nil, ErrBadRequest
	}
	return tracks, err
}
