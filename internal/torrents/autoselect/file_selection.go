package autoselect

import (
	"context"
	"fmt"
	"seanime/internal/api/anilist"
	"seanime/internal/debrid/debrid"
	"seanime/internal/extension"
	hibiketorrent "seanime/internal/extension/hibike/torrent"
	torrentanalyzer "seanime/internal/torrents/analyzer"
	"seanime/internal/util"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/samber/lo"
)

type loadedTorrentLookup interface {
	HasLoadedTorrent(infoHash string) (*torrent.Torrent, bool)
}

const (
	MaxTorrentCandidatesToCheck = 3
	MaxAnalyzedTorrents         = 3
)

// candidateHedge is how long a torrent candidate is checked alone before the
// next one starts next to it. Most answer in about 2 s (metadata from the
// swarm); a dead or slow swarm can take the full minute addTorrentMagnet
// allows, which every start used to wait out before trying the next release.
var candidateHedge = 3 * time.Second

func (s *AutoSelect) selectFile(
	ctx context.Context,
	media *anilist.CompleteAnime,
	episodeNumber int,
	torrents []*hibiketorrent.AnimeTorrent,
	mode SelectionMode,
	torrentClient TorrentClient,
	debridClient debrid.Provider,
) (*Result, error) {
	// Go through the top torrents
	limit := MaxTorrentCandidatesToCheck
	if len(torrents) < limit {
		limit = len(torrents)
	}
	if mode == SelectionModeTorrent && torrentClient != nil {
		return s.raceTorrentCandidates(ctx, media, episodeNumber, torrents[:limit], torrentClient)
	}

	analyzedCount := 0

	for i := 0; i < limit; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		t := torrents[i]

		if analyzedCount >= MaxAnalyzedTorrents {
			break
		}

		s.logger.Debug().Msgf("autoselect: Checking torrent candidate: %s", t.Name)
		s.log(fmt.Sprintf("Checking torrent candidate: %s", t.Name))
		s.updateCandidateStatus(ctx, t.Name, "analyzing")

		providerExt, ok := s.torrentRepository.GetAnimeProviderExtension(t.Provider)
		if !ok {
			s.logger.Warn().Str("provider", t.Provider).Msg("autoselect: Provider not found")
			s.updateCandidateStatus(ctx, t.Name, "skipped")
			continue
		}

		var res *Result
		var err error

		switch mode {
		case SelectionModeDebrid:
			if debridClient != nil {
				res, err = s.selectFileFromDebrid(ctx, media, episodeNumber, t, providerExt, debridClient)
			} else {
				s.logger.Error().Msg("autoselect: Debrid client is nil but mode is Debrid")
				s.updateCandidateStatus(ctx, t.Name, "skipped")
				continue
			}
		case SelectionModeTorrent:
			s.logger.Error().Msg("autoselect: Torrent client is nil but mode is Torrent")
			s.updateCandidateStatus(ctx, t.Name, "skipped")
			continue
		}

		if err == nil && res != nil {
			s.updateCandidateStatus(ctx, t.Name, "selected")
			return res, nil
		}

		if err != nil {
			s.logger.Warn().Err(err).Msgf("autoselect: Could not select file for %s", t.Name)
		}
		s.updateCandidateStatus(ctx, t.Name, "skipped")

		// Count the analysis attempt if we actually tried
		analyzedCount++
	}

	return nil, ErrNoFileFound
}

// raceTorrentCandidates checks the candidates in rank order, starting the
// next one candidateHedge after the last while none has answered, or at once
// when every running check has failed. The first to succeed plays. The checks
// still running are cancelled, and a torrent one of them added anyway is
// removed.
func (s *AutoSelect) raceTorrentCandidates(
	ctx context.Context,
	media *anilist.CompleteAnime,
	episodeNumber int,
	candidates []*hibiketorrent.AnimeTorrent,
	client TorrentClient,
) (*Result, error) {
	// The torrent client holds one torrent per info hash, so cancelling a
	// duplicate's check would drop the winner's torrent with it.
	seen := map[string]bool{}
	candidates = lo.Filter(candidates, func(t *hibiketorrent.AnimeTorrent, _ int) bool {
		hash := strings.ToLower(t.InfoHash)
		if hash == "" {
			return true
		}
		if seen[hash] {
			return false
		}
		seen[hash] = true
		return true
	})
	winner := race(ctx, len(candidates), candidateHedge, func(ctx context.Context, i int) (*Result, error) {
		t := candidates[i]
		providerExt, ok := s.torrentRepository.GetAnimeProviderExtension(t.Provider)
		if !ok {
			s.logger.Warn().Str("provider", t.Provider).Msg("autoselect: Provider not found")
			s.updateCandidateStatus(ctx, t.Name, "skipped")
			return nil, fmt.Errorf("provider %s not found", t.Provider)
		}
		s.logger.Debug().Msgf("autoselect: Checking torrent candidate: %s", t.Name)
		s.log(fmt.Sprintf("Checking torrent candidate: %s", t.Name))
		s.updateCandidateStatus(ctx, t.Name, "analyzing")
		res, err := s.selectFileFromTorrentClient(ctx, media, episodeNumber, t, providerExt, client)
		if err != nil || res == nil {
			// A check cancelled because another won reports nothing.
			if ctx.Err() == nil {
				if err != nil {
					s.logger.Warn().Err(err).Msgf("autoselect: Could not select file for %s", t.Name)
				}
				s.updateCandidateStatus(ctx, t.Name, "skipped")
			}
			return nil, fmt.Errorf("no file selected from %s: %w", t.Name, err)
		}
		return res, nil
	}, func(winner, late *Result) {
		s.dropLoser(client, winner, late)
	})
	if err := ctx.Err(); err != nil {
		s.dropLoser(client, nil, winner)
		return nil, err
	}
	if winner == nil {
		return nil, ErrNoFileFound
	}
	client.DropExcessTorrents(winner.Torrent)
	s.updateCandidateStatus(ctx, winner.OriginalTorrent.Name, "selected")
	return winner, nil
}

// race runs check for 0..n-1 in order, starting the next one hedge after the
// last start while none has succeeded, or at once when none is running. It
// returns the first success and cancels the context of the checks still
// running; any of them that succeeds anyway is passed to late with the
// winner. Nil when every check fails or ctx ends.
func race[T any](ctx context.Context, n int, hedge time.Duration, check func(ctx context.Context, i int) (T, error), late func(winner, late T)) T {
	type outcome struct {
		value T
		err   error
	}
	var zero T
	raceCtx, cancel := context.WithCancel(ctx)
	results := make(chan outcome, n)
	running, next := 0, 0
	start := func() {
		i := next
		next++
		running++
		go func() {
			value, err := check(raceCtx, i)
			results <- outcome{value, err}
		}()
	}
	finish := func(winner T) T {
		cancel()
		go func(pending int) {
			for ; pending > 0; pending-- {
				if o := <-results; o.err == nil {
					late(winner, o.value)
				}
			}
		}(running)
		return winner
	}
	if n == 0 {
		return finish(zero)
	}
	start()
	timer := time.NewTimer(hedge)
	defer timer.Stop()
	for running > 0 {
		select {
		case <-timer.C:
			if next < n {
				start()
			}
			timer.Reset(hedge)
		case o := <-results:
			running--
			if o.err == nil {
				return finish(o.value)
			}
			if running == 0 && next < n {
				start()
				timer.Reset(hedge)
			}
		case <-ctx.Done():
			return finish(zero)
		}
	}
	return finish(zero)
}

// dropLoser removes the torrent of a candidate that was not picked, when it
// was added for that candidate and is not the winner's.
func (s *AutoSelect) dropLoser(client TorrentClient, winner, loser *Result) {
	if loser == nil || loser.Torrent == nil || !loser.owned ||
		(winner != nil && winner.Torrent != nil && loser.Torrent.InfoHash() == winner.Torrent.InfoHash()) {
		return
	}
	client.RemoveCandidateTorrent(loser.Torrent)
}

func (s *AutoSelect) selectFileFromTorrentClient(
	ctx context.Context,
	media *anilist.CompleteAnime,
	episodeNumber int,
	t *hibiketorrent.AnimeTorrent,
	providerExt extension.AnimeTorrentProviderExtension,
	client TorrentClient,
) (res *Result, err error) {
	defer util.HandlePanicInModuleWithError("autoselect/selectFileFromTorrentClient", &err)

	var addedTorrent *torrent.Torrent
	owned := false
	release := func() {}
	defer func() { release() }()
	if t.InfoHash != "" {
		if lookup, ok := client.(loadedTorrentLookup); ok {
			if existing, found := lookup.HasLoadedTorrent(t.InfoHash); found {
				s.logger.Debug().Str("infoHash", t.InfoHash).Msg("autoselect: Reusing already-loaded torrent without magnet scrape")
				addedTorrent = existing
			}
		}
	}

	if addedTorrent == nil {
		s.logger.Trace().Msgf("autoselect: Getting torrent magnet")
		magnet, resolveErr := s.torrentRepository.ResolveMagnetLink(t)
		if resolveErr != nil {
			s.logger.Warn().Err(resolveErr).Msgf("autoselect: Error resolving magnet link for %s", t.Link)
			return nil, resolveErr
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		s.logger.Debug().Msgf("autoselect: Adding torrent %s from magnet", t.Link)

		addedTorrent, owned, release, err = client.AddCandidateTorrent(ctx, magnet)
		if err != nil {
			s.logger.Warn().Err(err).Msgf("autoselect: Error adding torrent %s", t.Link)
			return nil, err
		}

		// Override magnet link
		t.MagnetLink = magnet
	}

	preserve, hasPreserve := ctx.Value(preserveFileKey).(preserveFileSpec)

	// Only one file, use it
	if len(addedTorrent.Files()) == 1 {
		tFile := addedTorrent.Files()[0]
		if !hasPreserve {
			addedTorrent.DownloadAll()
		}
		return &Result{
			Torrent:         addedTorrent,
			File:            tFile,
			OriginalTorrent: t,
			owned:           owned,
		}, nil
	}

	// get file paths
	filepaths := lo.Map(addedTorrent.Files(), func(f *torrent.File, _ int) string {
		return f.DisplayPath()
	})

	if len(filepaths) == 0 {
		return nil, fmt.Errorf("no files found")
	}

	// Remove the torrent on mismatch only if it was added for this candidate
	// and nothing else uses it now (an active stream, another candidate).
	cancel := func() {
		if !owned {
			return
		}
		release()
		go client.RemoveCandidateTorrent(addedTorrent)
	}

	analyzer := torrentanalyzer.NewAnalyzer(&torrentanalyzer.NewAnalyzerOptions{
		Logger:              s.logger,
		Filepaths:           filepaths,
		Media:               media,
		PlatformRef:         s.platform,
		MetadataProviderRef: s.metadataProvider,
		ForceMatch:          true,
	})

	analysis, err := analyzer.AnalyzeTorrentFiles()
	if err != nil {
		cancel()
		return nil, err
	}

	analysisFile, found := analysis.GetFileByAniDBEpisode(strconv.Itoa(episodeNumber))
	if !found {
		cancel()
		return nil, fmt.Errorf("episode not found")
	}

	preserveSameTorrent := hasPreserve && strings.EqualFold(preserve.infoHash, addedTorrent.InfoHash().HexString())

	// Download the file and unselect the rest (never deprioritizing an active preserved file).
	for i, f := range addedTorrent.Files() {
		if i != analysisFile.GetIndex() {
			if preserveSameTorrent && f.Path() == preserve.filePath {
				continue
			}
			f.SetPriority(torrent.PiecePriorityNone)
		}
	}
	tFile := addedTorrent.Files()[analysisFile.GetIndex()]
	if !hasPreserve {
		tFile.Download()
	}

	s.log(fmt.Sprintf("Selected file: %s", tFile.DisplayPath()))

	return &Result{
		Torrent:         addedTorrent,
		File:            tFile,
		AnalysisFile:    analysisFile,
		OriginalTorrent: t,
		owned:           owned,
	}, nil
}

func (s *AutoSelect) selectFileFromDebrid(
	ctx context.Context,
	media *anilist.CompleteAnime,
	episodeNumber int,
	t *hibiketorrent.AnimeTorrent,
	providerExt extension.AnimeTorrentProviderExtension,
	client debrid.Provider,
) (*Result, error) {

	s.logger.Trace().Msgf("autoselect: Getting torrent magnet")
	magnet, err := providerExt.GetProvider().GetTorrentMagnetLink(t)
	if err != nil {
		s.logger.Warn().Err(err).Msgf("autoselect: Error scraping magnet link for %s", t.Link)
		return nil, err
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Override magnet link
	t.MagnetLink = magnet

	s.logger.Debug().Msgf("autoselect: Checking debrid info for %s", t.Link)

	info, err := client.GetTorrentInfo(debrid.GetTorrentInfoOptions{
		MagnetLink: magnet,
		InfoHash:   t.InfoHash,
	})
	if err != nil {
		s.logger.Warn().Err(err).Msgf("autoselect: Error getting debrid info %s", t.Link)
		return nil, err
	}

	filepaths := lo.Map(info.Files, func(f *debrid.TorrentItemFile, _ int) string {
		return f.Path
	})

	if len(filepaths) == 0 {
		return nil, fmt.Errorf("no files found")
	}

	analyzer := torrentanalyzer.NewAnalyzer(&torrentanalyzer.NewAnalyzerOptions{
		Logger:              s.logger,
		Filepaths:           filepaths,
		Media:               media,
		PlatformRef:         s.platform,
		MetadataProviderRef: s.metadataProvider,
		ForceMatch:          true,
	})

	analysis, err := analyzer.AnalyzeTorrentFiles()
	if err != nil {
		return nil, err
	}

	analysisFile, found := analysis.GetFileByAniDBEpisode(strconv.Itoa(episodeNumber))
	if !found {
		return nil, fmt.Errorf("episode not found")
	}

	tFile := info.Files[analysisFile.GetIndex()]
	s.logger.Debug().Msgf("autoselect: Selected debrid file %s", tFile.Name)
	s.log(fmt.Sprintf("Selected debrid file: %s", tFile.Name))

	return &Result{
		DebridTorrent:   info,
		DebridFileID:    tFile.ID,
		AnalysisFile:    analysisFile,
		OriginalTorrent: t,
	}, nil
}
