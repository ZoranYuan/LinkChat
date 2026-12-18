package message

import (
	dm "IM_backend/core/domain/message"
	"context"
	"testing"
)

type attachmentRights struct{ dm.MessageAttachmentRepository }

func (attachmentRights) CanReference(_ context.Context, user, file string) (bool, error) {
	return user == "8" && file == "99", nil
}
func TestAttachmentReferenceBeforePublish(t *testing.T) {
	a := MessageApplication{messageAttachmentsRepository: attachmentRights{}}
	for _, kind := range []dm.MessageType{dm.Image, dm.Video, dm.File} {
		dto := SendMessageDTO{Type: int(kind), SenderID: "7", FileID: "99"}
		if a.authorizeAttachment(t.Context(), dto) == nil {
			t.Fatal("foreign file allowed", kind)
		}
		dto.SenderID = "8"
		if err := a.authorizeAttachment(t.Context(), dto); err != nil {
			t.Fatal(err)
		}
	}
}
