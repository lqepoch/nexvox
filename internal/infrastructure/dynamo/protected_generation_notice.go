package dynamo

import (
	"errors"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

// ErrInvalidGenerationNotice indicates that an apparent protected binding modification could not be validated.
// ErrInvalidGenerationNotice 表示疑似受保护关联更新未能通过校验。
var ErrInvalidGenerationNotice = errors.New("invalid protected generation stream record")

// GenerationNotice is a wake signal, not authority to grant access or evidence of socket closure.
// GenerationNotice 是唤醒信号，不授予访问权限，也不是套接字关闭证据。
type GenerationNotice struct {
	Principal  sessionregistry.Principal
	Generation session.Generation
}

// ProtectedGenerationNotice decodes only an exact protected generation advance from a caller-verified stream.
// ProtectedGenerationNotice 仅从调用方已核验的流解码确切的受保护会话代次推进。
func ProtectedGenerationNotice(event stream.Record) (GenerationNotice, bool, error) {
	if event.EventName != stream.OperationTypeModify || event.Dynamodb == nil {
		return GenerationNotice{}, false, nil
	}
	image := event.Dynamodb
	pk, ok := image.Keys["pk"].(*stream.AttributeValueMemberS)
	if !ok || pk == nil || !strings.HasPrefix(pk.Value, "binding#") {
		return GenerationNotice{}, false, nil
	}
	key, oldRow, newRow := streamValues(image.Keys), streamValues(image.OldImage), streamValues(image.NewImage)
	if len(key) != 2 || oldRow == nil || newRow == nil {
		return GenerationNotice{}, false, ErrInvalidGenerationNotice
	}
	before, errA := readProtectedBinding(oldRow, key)
	after, errB := readProtectedBinding(newRow, key)
	if errA != nil || errB != nil {
		return GenerationNotice{}, false, ErrInvalidGenerationNotice
	}
	a, b := before.Actor, after.Actor
	if a.Generation == b.Generation {
		return GenerationNotice{}, false, nil
	}
	if !before.Active || !after.Active || before.ValidUntil != after.ValidUntil ||
		b.Generation <= a.Generation || b.Generation-a.Generation != 1 || b.Revision <= a.Revision || b.Revision-a.Revision != 1 {
		return GenerationNotice{}, false, ErrInvalidGenerationNotice
	}
	latest := b.Generation
	b.Generation, b.Revision = a.Generation, a.Revision
	if a != b {
		return GenerationNotice{}, false, ErrInvalidGenerationNotice
	}
	principal, err := sessionregistry.NewPrincipal(a.Tenant, a.Account.String())
	if err != nil {
		return GenerationNotice{}, false, ErrInvalidGenerationNotice
	}
	return GenerationNotice{Principal: principal, Generation: latest}, true, nil
}

func streamValues(raw map[string]stream.AttributeValue) map[string]types.AttributeValue {
	if len(raw) == 0 || len(raw) > 11 {
		return nil
	}
	result := make(map[string]types.AttributeValue, len(raw))
	for name, value := range raw {
		switch value := value.(type) {
		case *stream.AttributeValueMemberS:
			if value == nil {
				return nil
			}
			result[name] = &types.AttributeValueMemberS{Value: value.Value}
		case *stream.AttributeValueMemberN:
			if value == nil {
				return nil
			}
			result[name] = &types.AttributeValueMemberN{Value: value.Value}
		case *stream.AttributeValueMemberBOOL:
			if value == nil {
				return nil
			}
			result[name] = &types.AttributeValueMemberBOOL{Value: value.Value}
		default:
			return nil
		}
	}
	return result
}
