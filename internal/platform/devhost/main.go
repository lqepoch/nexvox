// Package devhost runs only the synthetic loopback chat development host.
// devhost 包仅运行使用模拟身份的回环聊天开发主机。
package devhost

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"

	"strings"

	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	appPublication "github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/observability"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
	"github.com/lqepoch/nexvox/internal/platform/localops"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

const (
	socketPath     = "/connection/websocket"
	syntheticTag   = "nexvox-local-test-"
	maxFixtureSize = 4096
	pollEvery      = 30 * time.Millisecond
	pollBudget     = 900 * time.Millisecond
	drainBudget    = 3 * time.Second
)

var (
	errUsage   = errors.New("use --fixture <owner-only JSON file> [--bind 127.0.0.1:PORT or [::1]:PORT] [--tls-cert ABSOLUTE_FILE --tls-key ABSOLUTE_FILE]")
	errBind    = errors.New("local bind must be literal 127.0.0.1 or ::1 with a port")
	errFixture = errors.New("invalid owner-only synthetic fixture")
	errRuntime = errors.New("local development host stopped unexpectedly")
)

type fixtureJSON struct {
	OperationBudget jsontext.Value             `json:"realtimeOperationBudget,omitempty"`
	Bearer          string                     `json:"syntheticBearer"`
	Tenant          string                     `json:"tenant"`
	World           string                     `json:"world"`
	Channel         string                     `json:"channel"`
	Actor           string                     `json:"actor"`
	AllowSend       bool                       `json:"allowSend"`
	AllowSubscribe  bool                       `json:"allowSubscribe"`
	Trade           *tradeFixtureJSON          `json:"trade"`
	Alliance        *allianceFixtureJSON       `json:"alliance"`
	Guild           *guildFixtureJSON          `json:"guild"`
	Party           *allianceFixtureJSON       `json:"party"`
	Raid            *allianceFixtureJSON       `json:"raid"`
	Map             *locationFixtureJSON       `json:"map"`
	Proximity       *locationFixtureJSON       `json:"proximity"`
	OwnBlocks       *ownBlocksFixtureJSON      `json:"ownBlocks"`
	WorldBroadcast  *worldBroadcastFixtureJSON `json:"worldBroadcast"`
	WorldMute       *worldMuteFixtureJSON      `json:"worldMute"`
	System          *systemFixtureJSON         `json:"system"`
	SensitiveTerms  jsontext.Value             `json:"sensitiveTerms,omitempty"`
	LegacyQuota     jsontext.Value             `json:"legacyWorldAcceptance,omitempty"`
	MaxTextBytes    jsontext.Value             `json:"maxTextBytes,omitempty"`

	AllowWorldHistory     bool                    `json:"allowWorldHistory,omitempty"`
	WorldBookmarkOrder    jsontext.Value          `json:"worldBookmarkOrder,omitempty"`
	AllowWorldBookmark    bool                    `json:"allowWorldBookmark,omitempty"`
	WorldHistoryViewer    *worldHistoryViewerJSON `json:"worldHistoryViewer,omitempty"`
	AllowWorldHistoryHide bool                    `json:"allowWorldHistoryHide,omitempty"`
	AllowWorldHistoryEdit bool                    `json:"allowWorldHistoryEdit,omitempty"`
}

type legacyQuotaFixtureJSON struct {
	MaxMessages      int            `json:"maxMessages"`
	WindowSeconds    int            `json:"windowSeconds"`
	MaxAcceptedBytes jsontext.Value `json:"maxAcceptedBytes,omitempty"`
}

type fixture struct {
	operationBudget          *centrifuge.OperationBudgetConfig
	digest                   [sha256.Size]byte
	scope                    channel.WorldChannelKey
	actor                    send.VerifiedActor
	canSend, canSubscribe    bool
	allowWorldHistory        bool
	allowWorldBookmark       bool
	worldBookmarkCommitOrder bool
	allowWorldHistoryHide    bool
	allowWorldHistoryEdit    bool
	worldHistoryViewer       *worldHistoryViewer
	trade                    *tradeFixture
	alliance                 *allianceFixture
	guild                    *guildFixture
	party, raid              *smallGroupFixture
	location                 *locationFixture
	ownBlocks                *ownBlocksFixture
	worldDirectQuota         int
	worldMute                *worldMuteFixture
	system                   *systemFixture
	contentFilter            contentFilter
	maxTextBytes             int
	legacyAcceptance         *memory.AcceptanceQuota
}

type localOptions struct {
	bind        netip.AddrPort
	fixturePath string
	tlsCert     string
	tlsKey      string
}

func input(args []string) (localOptions, error) {
	flags := flag.NewFlagSet("nexvox-local", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var out localOptions
	bind := "127.0.0.1:0"
	// A second selector must not replace a reviewed fixture, bind or keypair.
	// 不允许第二个选择参数替换已审阅的测试数据、监听地址或密钥对。
	once := func(name, description string, dest *string, present *bool) {
		seen := false
		flags.Func(name, description, func(value string) error {
			if seen {
				return errUsage
			}
			seen = true
			if present != nil {
				*present = true
			}
			*dest = value
			return nil
		})
	}
	var certProvided, keyProvided bool
	once("fixture", "owner-only synthetic fixture", &out.fixturePath, nil)
	once("bind", "literal loopback", &bind, nil)
	once("tls-cert", "optional owner-only local certificate chain", &out.tlsCert, &certProvided)
	once("tls-key", "optional owner-only local private key", &out.tlsKey, &keyProvided)
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || out.fixturePath == "" ||
		certProvided != keyProvided || (certProvided && (out.tlsCert == "" || out.tlsKey == "")) {
		return localOptions{}, errUsage
	}
	address, err := netip.ParseAddrPort(bind)
	if err != nil || (address.Addr() != netip.MustParseAddr("127.0.0.1") && address.Addr() != netip.IPv6Loopback()) {
		return localOptions{}, errBind
	}
	out.bind = address
	return out, nil
}

func loadFixture(path string) (fixture, error) {
	before, err := os.Lstat(path)
	if err != nil || !ownerOnly(before) {
		return fixture{}, errFixture
	}
	file, err := openFixture(path)
	if err != nil {
		return fixture{}, errFixture
	}
	defer file.Close()
	opened, err := file.Stat()
	// Confirm the opened descriptor is the same owner-only regular file, not a replaced link.
	// 确认已打开描述符指向同一仅属主可访问的常规文件，而不是被替换的链接。
	if err != nil || !ownerOnly(opened) || !os.SameFile(before, opened) || opened.Size() > maxFixtureSize {
		return fixture{}, errFixture
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxFixtureSize+1))
	var parsed fixtureJSON
	if err != nil || len(raw) > maxFixtureSize || json.Unmarshal(raw, &parsed, json.RejectUnknownMembers(true)) != nil {
		return fixture{}, errFixture
	}
	// Validate independent fixture principals before creating any runtime or listener.
	// 创建运行环境或监听器前校验测试角色彼此独立。
	if err := validateFixtureRoles(parsed); err != nil {
		return fixture{}, err
	}
	digest, valid := localCredentialDigest(parsed.Bearer)
	if !valid || (!parsed.AllowSend && !parsed.AllowSubscribe) {
		return fixture{}, errFixture
	}
	tenant, tErr := channel.ParseTenantID(parsed.Tenant)
	world, wErr := channel.ParseWorldID(parsed.World)
	topic, cErr := channel.ParseChannelID(parsed.Channel)
	_, aErr := message.ParseID(parsed.Actor)
	if errors.Join(tErr, wErr, cErr, aErr) != nil {
		return fixture{}, errFixture
	}
	if parsed.AllowWorldBookmark && !parsed.AllowWorldHistory || (parsed.AllowWorldHistoryHide || parsed.AllowWorldHistoryEdit) && parsed.WorldHistoryViewer == nil {
		return fixture{}, errFixture
	}
	commitOrder := len(parsed.WorldBookmarkOrder) != 0
	if commitOrder && (string(parsed.WorldBookmarkOrder) != `"commit"` || parsed.WorldHistoryViewer == nil ||
		!parsed.AllowWorldHistory || !parsed.AllowWorldBookmark) {
		return fixture{}, errFixture
	}
	viewer, err := loadWorldHistoryViewer(parsed, tenant)
	if err != nil {
		return fixture{}, err
	}
	scope, err := channel.NewWorldChannelKey(tenant, world, topic)
	if err != nil {
		return fixture{}, errFixture
	}
	optionalTrade, err := loadTradeFixture(parsed, scope)
	if err != nil {
		return fixture{}, err
	}
	optionalAlliance, err := loadAllianceFixture(parsed, scope)
	if err != nil {
		return fixture{}, err
	}
	optionalGuild, err := loadGuildFixture(parsed, scope)
	if err != nil {
		return fixture{}, err
	}
	optionalOwnBlocks, err := loadOwnBlocksFixture(parsed)
	if err != nil {
		return fixture{}, err
	}
	optionalWorldMute, err := loadWorldMuteFixture(parsed)
	if err != nil {
		return fixture{}, err
	}
	optionalParty, optionalRaid, err := loadSmallGroups(parsed, scope)
	if err != nil {
		return fixture{}, err
	}
	location, err := loadLocationFixture(parsed, scope)
	if err != nil {
		return fixture{}, err
	}
	system, err := loadSystemFixture(parsed, scope)
	if err != nil {
		return fixture{}, err
	}
	content, err := loadContentFilter(parsed.SensitiveTerms)
	if err != nil {
		return fixture{}, err
	}
	textByteLimit, err := loadTextByteLimit(parsed.MaxTextBytes)
	if err != nil {
		return fixture{}, err
	}
	worldQuota := 0
	if parsed.WorldBroadcast != nil {
		worldQuota = parsed.WorldBroadcast.Quota
		if !parsed.AllowSend || worldQuota < 1 || worldQuota > 1000 {
			return fixture{}, errFixture
		}
	}
	var acceptanceQuota *memory.AcceptanceQuota
	if len(parsed.LegacyQuota) != 0 {
		var limits legacyQuotaFixtureJSON
		if json.Unmarshal(parsed.LegacyQuota, &limits, json.RejectUnknownMembers(true)) != nil ||
			!parsed.AllowSend || limits.MaxMessages < 1 || limits.MaxMessages > 256 ||
			limits.WindowSeconds < 1 || limits.WindowSeconds > 60 {
			return fixture{}, errFixture
		}
		var maxBytes int
		if len(limits.MaxAcceptedBytes) != 0 {
			perMessage := textByteLimit
			if perMessage == 0 {
				perMessage = appPublication.MaxBytes
			}
			if json.Unmarshal(limits.MaxAcceptedBytes, &maxBytes) != nil || maxBytes < perMessage || maxBytes > memory.MaxAcceptanceWindowBytes {
				return fixture{}, errFixture
			}
		}
		acceptanceQuota = &memory.AcceptanceQuota{Route: scope, Actor: parsed.Actor, MaxMessages: limits.MaxMessages,
			MaxAcceptedBytes: maxBytes, Window: time.Duration(limits.WindowSeconds) * time.Second}
	}
	budget, err := loadOperationBudget(parsed.OperationBudget, optionalTrade != nil && optionalTrade.history != nil)
	if err != nil {
		return fixture{}, err
	}
	return fixture{
		operationBudget:  budget,
		legacyAcceptance: acceptanceQuota,
		system:           system,
		contentFilter:    content,
		maxTextBytes:     textByteLimit,
		worldDirectQuota: worldQuota,
		worldMute:        optionalWorldMute,
		alliance:         optionalAlliance,
		guild:            optionalGuild,
		party:            optionalParty,
		raid:             optionalRaid,
		location:         location,
		ownBlocks:        optionalOwnBlocks,
		trade:            optionalTrade,
		digest:           digest, scope: scope,
		actor:   send.VerifiedActor{Tenant: tenant, Subject: parsed.Actor},
		canSend: parsed.AllowSend, canSubscribe: parsed.AllowSubscribe,

		allowWorldHistory:        parsed.AllowWorldHistory,
		allowWorldBookmark:       parsed.AllowWorldBookmark,
		allowWorldHistoryHide:    parsed.AllowWorldHistoryHide,
		allowWorldHistoryEdit:    parsed.AllowWorldHistoryEdit,
		worldHistoryViewer:       viewer,
		worldBookmarkCommitOrder: commitOrder,
	}, nil
}

func localCredentialDigest(raw string) ([sha256.Size]byte, bool) {
	suffix, prefixed := strings.CutPrefix(raw, syntheticTag)
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(suffix)
	if !prefixed || len(suffix) != 43 || err != nil || len(decoded) != 32 || strings.ContainsAny(suffix, "\r\n") {
		return [sha256.Size]byte{}, false
	}
	return sha256.Sum256([]byte(raw)), true
}

func chatConfig(cfg fixture, expiresAt time.Time) localchat.Config {
	return localchat.Config{
		OperationBudget: cfg.operationBudget,
		Verify: func(ctx context.Context, token string) (localchat.Identity, error) {
			presented := sha256.Sum256([]byte(token))
			if ctx.Err() != nil || subtle.ConstantTimeCompare(presented[:], cfg.digest[:]) != 1 ||
				!time.Now().Before(expiresAt) {
				return localchat.Identity{}, httpapi.ErrUnauthenticated
			}
			return localchat.Identity{Actor: cfg.actor, ExpiresAt: expiresAt}, nil
		},
		Check: func(ctx context.Context, actor send.VerifiedActor, scope channel.WorldChannelKey, action authorization.Action) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if actor != cfg.actor || scope != cfg.scope || !time.Now().Before(expiresAt) {
				return authorization.ErrDenied
			}
			if (action == authorization.Publish && cfg.canSend) || (action == authorization.Subscribe && cfg.canSubscribe) {
				return nil
			}
			return authorization.ErrDenied
		},
		Memory: memory.Config{MaxRecords: 256, MaxAttempts: 3, Now: time.Now, AcceptanceQuota: cfg.legacyAcceptance},
		Send: send.Config{Timeout: time.Second, Now: time.Now,
			CheckContent: cfg.legacyContentCheck(),
			NewID: func(ctx context.Context) (message.ID, error) {
				if err := ctx.Err(); err != nil {
					return message.ID{}, err
				}
				var source [16]byte
				if _, err := rand.Read(source[:]); err != nil {
					return message.ID{}, err
				}
				if err := ctx.Err(); err != nil {
					return message.ID{}, err
				}
				return message.ParseID("local-" + hex.EncodeToString(source[:]))
			}},
		Dispatch: dispatch.Config{Tenant: cfg.scope.Tenant(), WorkerID: "local-dev-worker", BatchSize: 8,
			Lease: time.Second, PublishTimeout: 75 * time.Millisecond, RetryDelay: 100 * time.Millisecond},
	}
}

func run(ctx context.Context, args []string, output io.Writer, diagnostics *logging.Pump) error {
	options, err := input(args)
	if err != nil {
		return err
	}
	cfg, err := loadFixture(options.fixturePath)
	if err != nil {
		return err
	}

	bind := options.bind
	tlsConfig, err := loadLocalTLS(options.tlsCert, options.tlsKey, bind.Addr())
	if err != nil {
		return err
	}

	network := "tcp4"
	if bind.Addr().Is6() {
		network = "tcp6"
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, network, bind.String())
	if err != nil {
		return errRuntime
	}
	defer listener.Close()
	if tlsConfig != nil {
		// Wrap only the one owned listener; HTTPS cannot fall back to HTTP.
		// 仅包装唯一自有的监听器；HTTPS 不得回退到 HTTP。
		listener = tls.NewListener(listener, tlsConfig)
	}
	expiresAt := time.Now().Add(30 * time.Minute)
	chatSettings := chatConfig(cfg, expiresAt)
	cfg.configureTrade(&chatSettings)
	cfg.configureSystem(&chatSettings)
	if diagnostics != nil {
		chatSettings.Diagnostics = diagnostics
	}
	worldMuteHTTP, worldUnmuteHTTP, err := cfg.configureWorldMute(&chatSettings, expiresAt)
	if err != nil {
		return errRuntime
	}
	cfg.configureWorldDirect(&chatSettings)
	cfg.configureWorldHistory(&chatSettings, expiresAt)
	allianceHTTP, err := cfg.configureAlliance(&chatSettings, expiresAt)
	if err != nil {
		return errRuntime
	}
	guildHTTP, err := cfg.configureGuild(&chatSettings, expiresAt)
	if err != nil {
		return errRuntime
	}
	partyHTTP, err := cfg.configureParty(&chatSettings, expiresAt)
	if err != nil {
		return errRuntime
	}
	raidHTTP, err := cfg.configureRaid(&chatSettings, expiresAt)
	if err != nil {
		return errRuntime
	}
	mapHTTP, proximityHTTP, locationHTTP, err := cfg.configureLocation(&chatSettings, expiresAt)
	if err != nil {
		return errRuntime
	}
	ownBlocksHTTP, err := cfg.configureOwnBlocks(ctx, chatSettings, expiresAt)
	if err != nil {
		return errRuntime
	}
	chat, err := localchat.New(chatSettings)
	if err != nil {
		return errRuntime
	}
	var phase lifecycle.Lifecycle
	var metrics observability.Recorder
	probes, err := localops.NewWithDiagnostics(listener, &phase, &metrics, diagnostics)
	if err != nil || ctx.Err() != nil {
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainBudget)
		defer cancel()
		_ = chat.Close(shutdown)
		if ctx.Err() != nil {
			return nil
		}
		return errRuntime
	}
	address := listener.Addr().String()
	mux := http.NewServeMux()
	mux.Handle("POST "+httpapi.SendMessagePath, commandAdmission(&phase, chat.SendHandler()))
	if handler := chat.WorldHistoryHandler(); handler != nil {
		mux.Handle("GET "+httpapi.ListMessagesPath, commandAdmission(&phase, handler))
	}
	if bookmark := chat.WorldBookmarkHandler(); bookmark != nil {
		mux.Handle(httpapi.WorldBookmarkPath, commandAdmission(&phase, bookmark))
	}
	if summary := chat.WorldBookmarkSummaryHandler(); summary != nil {
		mux.Handle(httpapi.WorldBookmarkSummaryPath, commandAdmission(&phase, summary))
	}
	if hide := chat.WorldHistoryHideHandler(); hide != nil {
		mux.Handle("PUT "+httpapi.WorldHistoryHidePath, commandAdmission(&phase, hide))
	}
	if edit := chat.WorldHistoryEditHandler(); edit != nil {
		mux.Handle(httpapi.WorldHistoryEditPath, commandAdmission(&phase, edit))
	}

	mux.Handle("GET "+socketPath, socketAdmission(&phase, chat.WebSocketHandler()))
	if cfg.trade != nil {
		tradeHTTP, err := cfg.newTradeHTTP(chat, expiresAt, chatSettings.Send.Timeout, chatSettings.Diagnostics)
		if err != nil {
			shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainBudget)
			defer cancel()
			_ = chat.Close(shutdown)
			return errRuntime
		}
		for _, path := range []string{httpapi.TradeBroadcastPath, httpapi.TradeCreatePath, httpapi.TradeArchivePath} {
			mux.Handle("POST "+path, commandAdmission(&phase, tradeHTTP))
		}
	}
	if cfg.worldDirectQuota > 0 {
		handler, err := cfg.newWorldDirectHTTP(chat, expiresAt, chatSettings)
		if err != nil {
			shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainBudget)
			defer cancel()
			_ = chat.Close(shutdown)
			return errRuntime
		}
		mux.Handle("POST "+httpapi.WorldBroadcastPath, commandAdmission(&phase, handler))
	}
	if cfg.system != nil {
		edge := systemHTTP{fixture: cfg.system, expires: expiresAt, owner: chat.System()}
		if edge.owner == nil {
			shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainBudget)
			defer cancel()
			_ = chat.Close(shutdown)
			return errRuntime
		}
		handler, err := httpapi.NewSystemAnnouncementHandler(edge, edge, chatSettings.Send.Timeout, chatSettings.Diagnostics)
		if err != nil {
			shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainBudget)
			defer cancel()
			_ = chat.Close(shutdown)
			return errRuntime
		}
		mux.Handle("POST "+httpapi.SystemAnnouncementPath, commandAdmission(&phase, handler))
	}
	if ownBlocksHTTP != nil {
		mux.Handle("GET "+httpapi.OwnBlocksPath, commandAdmission(&phase, ownBlocksHTTP))
		mux.Handle("POST "+httpapi.OwnBlocksPath, commandAdmission(&phase, ownBlocksHTTP))
	}
	if guildHTTP != nil {
		mux.Handle("POST "+httpapi.GuildMembershipPath, commandAdmission(&phase, guildHTTP))
	}
	if partyHTTP != nil {
		mux.Handle("POST "+httpapi.PartyMembershipPath, commandAdmission(&phase, partyHTTP))
	}
	if raidHTTP != nil {
		mux.Handle("POST "+httpapi.RaidMembershipPath, commandAdmission(&phase, raidHTTP))
	}
	if mapHTTP != nil {
		mux.Handle("POST "+httpapi.MapAssignmentPath, commandAdmission(&phase, mapHTTP))
	}
	if proximityHTTP != nil {
		mux.Handle("POST "+httpapi.ProximityAssignmentPath, commandAdmission(&phase, proximityHTTP))
	}
	if locationHTTP != nil {
		mux.Handle(httpapi.LocationSelfPath, commandAdmission(&phase, locationHTTP))
	}
	if worldMuteHTTP != nil {
		mux.Handle("POST "+httpapi.WorldMutePath, commandAdmission(&phase, worldMuteHTTP))
		mux.Handle("POST "+httpapi.WorldUnmutePath, commandAdmission(&phase, worldUnmuteHTTP))
	}
	if allianceHTTP != nil {
		mux.Handle("POST "+httpapi.AllianceMembershipPath, commandAdmission(&phase, allianceHTTP))
	}
	for _, path := range []string{localops.LivePath, localops.ReadyPath, localops.MetricsPath} {
		mux.Handle(path, probes)
	}
	server := &http.Server{
		Handler: literalHost(address, mux), ReadHeaderTimeout: time.Second, ReadTimeout: 3 * time.Second,
		WriteTimeout: 3 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 8 * 1024,
		ErrorLog: log.New(io.Discard, "", 0), TLSConfig: tlsConfig,
	}
	// Stop the worker explicitly after closing admission, not implicitly from the signal context.
	// 关闭准入后显式停止工作协程，不让信号上下文提前隐式取消它。
	pollCtx, stopPoll := context.WithCancel(context.WithoutCancel(ctx))
	defer stopPoll()
	served, polled := make(chan error, 1), make(chan error, 1)
	// The app and bound listener are ready for local admission; this is not a broker health assertion.
	// 应用及已绑定监听器可接收本地工作；这不是消息代理健康状态声明。
	phase.MarkReady()
	go func() { served <- server.Serve(listener) }()
	go func() { polled <- poll(pollCtx, chat, &metrics) }()
	var failed bool
	var serverEnded, pollEnded bool
	var announceErr error
	if tlsConfig == nil {
		_, announceErr = fmt.Fprintln(output, "http://"+address)
	} else {
		_, announceErr = fmt.Fprintln(output, "https://"+address)
	}
	if announceErr != nil {
		failed = true
	} else {
		diagnostics.TryLog(logging.Event{Module: logging.Platform, Code: logging.ModuleStarted})
		select {
		case <-ctx.Done():
		case err := <-served:
			serverEnded = true
			failed = !errors.Is(err, http.ErrServerClosed)
		case err := <-polled:
			pollEnded = true
			failed = err != nil
		}
	}
	phaseDone := phase.BeginDrain()
	stopPoll()
	diagnostics.TryLog(logging.Event{Module: logging.Operations, Code: logging.StateTransition})
	drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainBudget)
	defer cancel()
	// Stop accepting HTTP and drain the application in parallel under one deadline.
	// 在同一个时限内并行停止接收 HTTP 请求并排空应用。
	appClosed := make(chan error, 1)
	go func() { appClosed <- chat.Close(drain) }()
	if err := server.Shutdown(drain); err != nil {
		failed = true
		_ = server.Close()
	}
	if !serverEnded {
		select {
		case err := <-served:
			failed = failed || !errors.Is(err, http.ErrServerClosed)
		case <-drain.Done():
			failed = true
		}
	}
	if !pollEnded {
		select {
		case err := <-polled:
			failed = failed || err != nil
		case <-drain.Done():
			failed = true
		}
	}
	select {
	case err := <-appClosed:
		failed = failed || err != nil
	case <-drain.Done():
		failed = true
	}
	select {
	case <-phaseDone:
	case <-drain.Done():
		failed = true
	}
	if failed {
		return errRuntime
	}
	diagnostics.TryLog(logging.Event{Module: logging.Platform, Code: logging.ModuleStopped})
	return nil
}

func commandAdmission(phase *lifecycle.Lifecycle, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		done, ok := phase.Admit()
		if !ok {
			unavailable(w)
			return
		}
		defer done()
		next.ServeHTTP(w, r)
	})
}

func socketAdmission(phase *lifecycle.Lifecycle, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The app closes upgraded sockets; never hold a CLI work lease for their whole lifetime.
		// 应用负责关闭已升级的套接字；CLI 不对全连接生命周期持有工作租约。
		if phase.State() != lifecycle.Ready {
			unavailable(w)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func unavailable(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "private, no-store")
	http.Error(w, "local chat unavailable", http.StatusServiceUnavailable)
}

func poll(ctx context.Context, chat *localchat.Chat, metrics *observability.Recorder) error {
	ticker := time.NewTicker(pollEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			attempt, cancel := context.WithTimeout(ctx, pollBudget)
			stats, err := chat.DispatchOnce(attempt)
			cancel()
			// A settled broker publication is not a client delivery, a read, or a durable write.
			// 已结算的消息代理发布不等于客户端送达、已读或持久化。
			for range stats.Acknowledged {
				metrics.Record(observability.MessagePublished)
			}
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return errRuntime
			}
		}
	}
}

func literalHost(address string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Match the bound literal Host and never accept forwarded authority.
		// 要求 Host 与绑定的字面地址一致；不接受代理转发的权限信息。
		for header := range r.Header {
			key := strings.ToLower(header)
			if key == "forwarded" || strings.HasPrefix(key, "x-forwarded-") {
				w.Header().Set("Cache-Control", "private, no-store")
				http.Error(w, "local requests only", http.StatusForbidden)
				return
			}
		}
		if r.Host != address {
			w.Header().Set("Cache-Control", "private, no-store")
			http.Error(w, "local requests only", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
