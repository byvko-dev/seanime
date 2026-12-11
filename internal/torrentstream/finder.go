package torrentstream

import (
	"context"
	"encoding/json"
	"fmt"
	"seanime/internal/api/anilist"
	"seanime/internal/database/db_bridge"
	hibiketorrent "seanime/internal/extension/hibike/torrent"
	"seanime/internal/library/anime"
	torrentanalyzer "seanime/internal/torrents/analyzer"
	"seanime/internal/torrents/autoselect"
	"seanime/internal/util"
	"seanime/internal/util/torrentutil"
	"strconv"
	"strings"

	"github.com/anacrolix/torrent"
	"github.com/samber/lo"
)

var (
	ErrNoTorrentsFound = fmt.Errorf("no torrents found, please select manually")
	ErrNoEpisodeFound  = fmt.Errorf("could not select episode from torrents, please select manually")
)

type (
	playbackTorrent struct {
		Torrent *torrent.Torrent
		File    *torrent.File
	}
)

// setPriorityDownloadStrategy sets piece priorities for optimal streaming experience
// This helps to optimize initial buffering, seeking, and end-of-file playback
func (r *Repository) setPriorityDownloadStrategy(t *torrent.Torrent, file *torrent.File) {
	torrentutil.PrioritizeDownloadPieces(t, file, r.logger)
}

func (r *Repository) setPreloadDownloadStrategy(t *torrent.Torrent, file *torrent.File) {
	highPriority := true
	if curFile, ok := r.client.currentFile.Get(); ok && curFile != nil && curFile.Length() > 0 && curFile.BytesCompleted() < curFile.Length() {
		highPriority = false
	}
	torrentutil.PrioritizePreloadPieces(t, file, highPriority, r.logger)
}

func autoSelectProfileFingerprint(profile *anime.AutoSelectProfile) string {
	if profile == nil {
		return ""
	}
	b, err := json.Marshal(profile)
	if err != nil {
		return ""
	}
	return string(b)
}

func (r *Repository) recordAutoSelectedBatch(mediaID int, profile *anime.AutoSelectProfile, t *torrent.Torrent, orig *hibiketorrent.AnimeTorrent) {
	if t == nil || orig == nil || len(t.Files()) <= 1 {
		return
	}
	copied := *orig
	r.batchReuseMu.Lock()
	r.lastAutoSelectedBatch = &autoSelectedBatch{
		MediaID:            mediaID,
		ProfileFingerprint: autoSelectProfileFingerprint(profile),
		InfoHash:           strings.ToLower(t.InfoHash().HexString()),
		OriginalTorrent:    &copied,
	}
	r.batchReuseMu.Unlock()
}

func (r *Repository) tryReuseActiveBatch(
	media *anilist.CompleteAnime,
	aniDbEpisode string,
	episodeNumber int,
	profile *anime.AutoSelectProfile,
	forPreload bool,
) (*playbackTorrent, bool) {
	if media == nil || r.client == nil {
		return nil, false
	}

	r.batchReuseMu.RLock()
	cached := r.lastAutoSelectedBatch
	r.batchReuseMu.RUnlock()

	if cached == nil || cached.MediaID != media.GetID() || cached.InfoHash == "" || cached.OriginalTorrent == nil {
		return nil, false
	}
	if cached.ProfileFingerprint != autoSelectProfileFingerprint(profile) {
		return nil, false
	}

	loadedTorrent, ok := r.client.HasLoadedTorrent(cached.InfoHash)
	if !ok || loadedTorrent == nil || len(loadedTorrent.Files()) <= 1 {
		return nil, false
	}

	if !r.autoSelect.MatchesProfile(cached.OriginalTorrent, profile) {
		return nil, false
	}

	filepaths := lo.Map(loadedTorrent.Files(), func(f *torrent.File, _ int) string {
		return f.DisplayPath()
	})
	if len(filepaths) == 0 {
		return nil, false
	}

	analyzer := torrentanalyzer.NewAnalyzer(&torrentanalyzer.NewAnalyzerOptions{
		Logger:              r.logger,
		Filepaths:           filepaths,
		Media:               media,
		PlatformRef:         r.platformRef,
		MetadataProviderRef: r.metadataProviderRef,
		ForceMatch:          true,
	})
	analysis, err := analyzer.AnalyzeTorrentFiles()
	if err != nil {
		return nil, false
	}

	var analysisFile *torrentanalyzer.File
	found := false
	if aniDbEpisode != "" {
		analysisFile, found = analysis.GetFileByAniDBEpisode(aniDbEpisode)
	}
	if !found {
		analysisFile, found = analysis.GetFileByAniDBEpisode(strconv.Itoa(episodeNumber))
	}
	if !found || analysisFile == nil {
		return nil, false
	}

	idx := analysisFile.GetIndex()
	if idx < 0 || idx >= len(loadedTorrent.Files()) {
		return nil, false
	}

	preservePath := ""
	if forPreload && r.client.currentTorrent.IsPresent() && r.client.currentFile.IsPresent() &&
		r.client.currentTorrent.MustGet().InfoHash() == loadedTorrent.InfoHash() {
		preservePath = r.client.currentFile.MustGet().Path()
	}

	for i, f := range loadedTorrent.Files() {
		if i != idx {
			if preservePath != "" && f.Path() == preservePath {
				continue
			}
			f.SetPriority(torrent.PiecePriorityNone)
		}
	}

	tFile := loadedTorrent.Files()[idx]
	if forPreload {
		r.setPreloadDownloadStrategy(loadedTorrent, tFile)
	} else {
		tFile.Download()
		r.setPriorityDownloadStrategy(loadedTorrent, tFile)
	}

	r.logger.Info().
		Str("infoHash", cached.InfoHash).
		Int("episode", episodeNumber).
		Bool("preload", forPreload).
		Msgf("torrentstream: Reused active batch torrent: %s -> %s", loadedTorrent.Name(), tFile.DisplayPath())

	return &playbackTorrent{
		Torrent: loadedTorrent,
		File:    tFile,
	}, true
}

func (r *Repository) findBestTorrent(ctx context.Context, media *anilist.CompleteAnime, aniDbEpisode string, episodeNumber int, forPreload ...bool) (ret *playbackTorrent, err error) {
	defer util.HandlePanicInModuleWithError("torrentstream/findBestTorrent", &err)

	isPreload := len(forPreload) > 0 && forPreload[0]

	r.logger.Debug().Msgf("torrentstream: Finding best torrent for %s, Episode %d", media.GetTitleSafe(), episodeNumber)

	if r.settings.IsAbsent() {
		return nil, fmt.Errorf("torrent streaming is disabled")
	}

	if !isPreload {
		r.sendStateEvent(eventLoading, TLSStateSearchingTorrents)
	}

	resolution := r.settings.MustGet().PreferredResolution
	if resolution == "" {
		resolution = "1080p"
	}
	profile := db_bridge.ResolveAutoSelectProfile(r.db, media.GetID(), resolution)

	if reused, ok := r.tryReuseActiveBatch(media, aniDbEpisode, episodeNumber, profile, isPreload); ok {
		r.client.lastMetadataDuration.Store(0)
		return reused, nil
	}

	searchCtx := ctx
	if isPreload && r.client.currentTorrent.IsPresent() && r.client.currentFile.IsPresent() {
		searchCtx = autoselect.WithPreserveFile(
			ctx,
			r.client.currentTorrent.MustGet().InfoHash().HexString(),
			r.client.currentFile.MustGet().Path(),
		)
	}

	result, err := r.autoSelect.FindBestTorrent(
		searchCtx,
		media,
		episodeNumber,
		profile,
		autoselect.SelectionModeTorrent,
		nil,
		r.client,
		nil,
	)
	if err != nil {
		r.logger.Error().Err(err).Msg("torrentstream: Auto-select failed")
		if err.Error() == "no torrents found" {
			return nil, ErrNoTorrentsFound
		}
		return nil, err
	}

	if result.Torrent == nil || result.File == nil {
		return nil, ErrNoEpisodeFound
	}

	r.logger.Info().Msgf("torrentstream: Auto-selected torrent: %s", result.Torrent.Name())
	r.logger.Debug().Msgf("torrentstream: Selected file: %s", result.File.DisplayPath())

	r.recordAutoSelectedBatch(media.GetID(), profile, result.Torrent, result.OriginalTorrent)

	// Set priority
	if isPreload {
		r.setPreloadDownloadStrategy(result.Torrent, result.File)
	} else {
		r.setPriorityDownloadStrategy(result.Torrent, result.File)
	}

	ret = &playbackTorrent{
		Torrent: result.Torrent,
		File:    result.File,
	}

	return ret, nil
}

// findBestTorrentFromManualSelection is like findBestTorrent but no need to search for the best torrent first
func (r *Repository) findBestTorrentFromManualSelection(ctx context.Context, t *hibiketorrent.AnimeTorrent, media *anilist.CompleteAnime, aniDbEpisode string, chosenFileIndex *int, forPreload ...bool) (*playbackTorrent, error) {
	isPreload := len(forPreload) > 0 && forPreload[0]

	r.logger.Debug().Msgf("torrentstream: Analyzing torrent from %s for %s", t.Link, media.GetTitleSafe())

	// Reuse already-loaded torrent if infoHash matches to avoid redundant magnet scrapes
	var selectedTorrent *torrent.Torrent
	reusedLoaded := false
	if t.InfoHash != "" {
		if existing, found := r.client.HasLoadedTorrent(t.InfoHash); found {
			selectedTorrent = existing
			reusedLoaded = true
			r.client.lastMetadataDuration.Store(0)
		}
	}

	if selectedTorrent == nil {
		// First, add the torrent
		magnet, err := r.torrentRepository.ResolveMagnetLink(t)
		if err != nil {
			r.logger.Error().Err(err).Msgf("torrentstream: Error scraping magnet link for %s", t.Link)
			return nil, fmt.Errorf("could not get magnet link from %s", t.Link)
		}
		t.MagnetLink = magnet
		selectedTorrent, err = r.client.AddTorrent(ctx, magnet)
		if err != nil {
			r.logger.Error().Err(err).Msgf("torrentstream: Error adding torrent %s", t.Link)
			return nil, err
		}
	}

	// If the torrent has only one file, return it
	if len(selectedTorrent.Files()) == 1 {
		tFile := selectedTorrent.Files()[0]
		if isPreload {
			r.setPreloadDownloadStrategy(selectedTorrent, tFile)
		} else {
			tFile.Download()
			r.setPriorityDownloadStrategy(selectedTorrent, tFile)
		}
		r.logger.Debug().Msgf("torrentstream: Found single file torrent: %s", tFile.DisplayPath())

		return &playbackTorrent{
			Torrent: selectedTorrent,
			File:    tFile,
		}, nil
	}

	var fileIndex int

	// If the file index is already selected
	if chosenFileIndex != nil {

		fileIndex = *chosenFileIndex

	} else {

		// We know the torrent has multiple files, so we'll need to analyze it
		filepaths := lo.Map(selectedTorrent.Files(), func(f *torrent.File, _ int) string {
			return f.DisplayPath()
		})

		if len(filepaths) == 0 {
			r.logger.Error().Msg("torrentstream: No files found in the torrent")
			return nil, fmt.Errorf("no files found in the torrent")
		}

		// Create a new Torrent Analyzer
		analyzer := torrentanalyzer.NewAnalyzer(&torrentanalyzer.NewAnalyzerOptions{
			Logger:              r.logger,
			Filepaths:           filepaths,
			Media:               media,
			PlatformRef:         r.platformRef,
			MetadataProviderRef: r.metadataProviderRef,
			ForceMatch:          true,
		})

		// Analyze torrent files
		analysis, err := analyzer.AnalyzeTorrentFiles()
		if err != nil {
			r.logger.Warn().Err(err).Msg("torrentstream: Error analyzing torrent files")
			if !reusedLoaded {
				// Remove torrent on failure
				go func() {
					_ = r.client.RemoveTorrent(selectedTorrent.InfoHash().AsString())
				}()
			}
			return nil, err
		}

		analysisFile, found := analysis.GetFileByAniDBEpisode(aniDbEpisode)
		// Check if analyzer found the episode
		if !found {
			r.logger.Error().Msgf("torrentstream: Failed to auto-select episode from torrent %s", selectedTorrent.Info().Name)
			if !reusedLoaded {
				// Remove torrent on failure
				go func() {
					_ = r.client.RemoveTorrent(selectedTorrent.InfoHash().AsString())
				}()
			}
			return nil, ErrNoEpisodeFound
		}

		r.logger.Debug().Msgf("torrentstream: Found corresponding file for episode %s: %s", aniDbEpisode, analysisFile.GetLocalFile().Name)

		fileIndex = analysisFile.GetIndex()

	}

	preservePath := ""
	if isPreload && r.client.currentTorrent.IsPresent() && r.client.currentFile.IsPresent() &&
		r.client.currentTorrent.MustGet().InfoHash() == selectedTorrent.InfoHash() {
		preservePath = r.client.currentFile.MustGet().Path()
	}

	// Download the file and unselect the rest
	for i, f := range selectedTorrent.Files() {
		if i != fileIndex {
			if preservePath != "" && f.Path() == preservePath {
				continue
			}
			f.SetPriority(torrent.PiecePriorityNone)
		}
	}
	//selectedTorrent.Files()[fileIndex].SetPriority(torrent.PiecePriorityNormal)
	r.logger.Debug().Msgf("torrentstream: Selected torrent %s", selectedTorrent.Files()[fileIndex].DisplayPath())

	tFile := selectedTorrent.Files()[fileIndex]
	if isPreload {
		r.setPreloadDownloadStrategy(selectedTorrent, tFile)
	} else {
		tFile.Download()
		r.setPriorityDownloadStrategy(selectedTorrent, tFile)
	}

	ret := &playbackTorrent{
		Torrent: selectedTorrent,
		File:    selectedTorrent.Files()[fileIndex],
	}

	return ret, nil
}
