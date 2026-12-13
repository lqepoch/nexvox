package protectedruntime

import (
	"context"
	"errors"
	"net/http"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/protectedchat"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/report"
)

func mountWorldReports(cfg *WorldReportConfig, route channel.WorldChannelKey, app *protectedchat.Application, d httpapi.SendDiagnostics) (http.Handler, error) {
	operator := func(ctx context.Context, raw string) (identity.Authenticated, error) {
		who, err := cfg.AuthenticateOperator(ctx, raw)
		if errors.Is(err, identity.ErrUnauthenticated) {
			return identity.Authenticated{}, httpapi.ErrUnauthenticated
		}
		if err != nil || ctx.Err() != nil {
			return identity.Authenticated{}, httpapi.ErrUnavailable
		}
		return who, nil
	}
	return httpapi.NewWorldReportHandler(httpapi.WorldReportOperations{
		Route: route,
		Submit: func(ctx context.Context, raw string, cmd report.Command) (message.ID, error) {
			ref, err := app.Bind(ctx, raw)
			if errors.Is(err, identity.ErrUnauthenticated) {
				return message.ID{}, httpapi.ErrUnauthenticated
			}
			if err != nil || ctx.Err() != nil {
				return message.ID{}, httpapi.ErrUnavailable
			}
			return cfg.Submit(ctx, ref, cmd)
		},
		List: func(ctx context.Context, raw, after string) (report.CasePage, error) {
			who, err := operator(ctx, raw)
			if err != nil {
				return report.CasePage{}, err
			}
			return cfg.List(ctx, who, after)
		},
		Evidence: func(ctx context.Context, raw string, id message.ID) (message.Envelope, error) {
			who, err := operator(ctx, raw)
			if err != nil {
				return message.Envelope{}, err
			}
			return cfg.Evidence(ctx, who, id)
		},
		Resolve: func(ctx context.Context, raw string, id message.ID, expected uint64, choice report.Disposition, retry message.ID) (report.Case, error) {
			who, err := operator(ctx, raw)
			if err != nil {
				return report.Case{}, err
			}
			return cfg.Resolve(ctx, who, id, expected, choice, retry)
		},
	}, d)
}
