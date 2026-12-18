package group

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	conversationapp "IM_backend/core/application/conversation"
	groupapp "IM_backend/core/application/group"
	"IM_backend/core/interfaces/http/response"
)

type Handler struct {
	groupApp        *groupapp.GroupApplication
	conversationApp *conversationapp.ConversationApplication
}

func NewHandler(groupApp *groupapp.GroupApplication, conversationApp *conversationapp.ConversationApplication) *Handler {
	return &Handler{
		groupApp:        groupApp,
		conversationApp: conversationApp,
	}
}

func (rh *Handler) Create(c *gin.Context) {

	userID := c.GetString("userId")

	if userID == "" {
		c.JSON(http.StatusUnauthorized, response.Error(http.StatusUnauthorized, "登录过期"))
		return
	}

	var req CreateGroupRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, response.Error(http.StatusBadRequest, "参数错误"))
		return
	}

	ctx := c.Request.Context()
	groupApp, err := rh.groupApp.Create(ctx, userID, req.GroupName, req.AvatarURL, req.Description)

	if err != nil {
		if errors.Is(err, groupapp.ErrInviteCodeUnavailable) {
			c.JSON(http.StatusServiceUnavailable, response.Error(http.StatusServiceUnavailable, err.Error()))
			return
		}
		c.JSON(http.StatusInternalServerError, response.Error(http.StatusInternalServerError, err.Error()))
		return
	}

	c.JSON(http.StatusOK, response.Success(CreateGroupResponse{
		GroupID:     groupApp.GroupID,
		Description: groupApp.Description,
		GroupName:   groupApp.GroupName,
		AvatarURL:   groupApp.AvatarURL,
		MemberCount: groupApp.MemberCount,
		InviteCode:  groupApp.InviteCode,
	}))
}

func (rh *Handler) Invite(c *gin.Context) {
	userID := c.GetString("userId")

	groupID := c.Param("groupId")

	if !validID(groupID) {
		c.JSON(http.StatusBadRequest, response.Error(http.StatusBadRequest, "参数错误"))
		return
	}

	if userID == "" {
		c.JSON(http.StatusUnauthorized, response.Error(http.StatusUnauthorized, "登录过期"))
		return
	}

	ctx := c.Request.Context()

	inviteCode, err := rh.groupApp.Invite(ctx, userID, groupID)

	if err != nil {
		if errors.Is(err, groupapp.ErrInviteCodeUnavailable) {
			c.JSON(http.StatusServiceUnavailable, response.Error(http.StatusServiceUnavailable, err.Error()))
			return
		}
		result(c, nil, err)
		return
	}

	c.JSON(http.StatusOK, response.Success(inviteCode))
}

func (rh *Handler) Join(c *gin.Context) {
	userID := c.GetString("userId")

	if userID == "" {
		c.JSON(http.StatusUnauthorized, response.Error(http.StatusUnauthorized, "登录过期"))
		return
	}

	var req JoinGroupRequest

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, response.Error(http.StatusBadRequest, "参数错误"))
		return
	}
	ctx := c.Request.Context()
	groupMemberApp, groupApp, err := rh.groupApp.Join(ctx, userID, req.InviteCode)

	if err != nil {
		result(c, nil, err)
		return
	}

	conversation, err := rh.conversationApp.FindConversationByGroupID(ctx, groupApp.GroupID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, response.Error(
			http.StatusInternalServerError,
			"加入群聊成功，但查询会话失败，请刷新会话列表",
		))
		return
	}

	c.JSON(http.StatusOK, response.Success(JoinGroupResponse{
		GroupID:        groupApp.GroupID,
		Description:    groupApp.Description,
		GroupName:      groupApp.GroupName,
		AvatarURL:      groupApp.AvatarURL,
		MemberCount:    groupApp.MemberCount,
		Role:           groupMemberApp.Role,
		JoinTime:       groupMemberApp.JoinTime,
		ConversationID: conversation.ConversationID,
		LatestSeq:      conversation.LatestSeq,
	}))
}

func validID(s string) bool {
	id, err := strconv.ParseInt(s, 10, 64)
	return err == nil && id > 0 && strconv.FormatInt(id, 10) == s
}

func managementIDs(c *gin.Context) (string, string, bool) {
	actor, id := c.GetString("userId"), c.Param("groupId")
	if actor == "" {
		c.JSON(401, response.Error(401, "登录过期"))
		return "", "", false
	}
	if !validID(id) {
		c.JSON(400, response.Error(400, "群聊 ID 无效"))
		return "", "", false
	}
	return actor, id, true
}

func result(c *gin.Context, data any, err error) {
	if err == nil {
		c.JSON(http.StatusOK, response.Success(data))
		return
	}
	var code int
	switch {
	case errors.Is(err, groupapp.ErrPermissionDenied), errors.Is(err, groupapp.ErrOwnerLeave):
		code = http.StatusForbidden
	case errors.Is(err, groupapp.ErrSelfKick), errors.Is(err, groupapp.ErrInvalidName), errors.Is(err, groupapp.ErrInviteCodeExpired):
		code = http.StatusBadRequest
	case errors.Is(err, groupapp.ErrGroupNotFound), errors.Is(err, groupapp.ErrNotGroupMember), errors.Is(err, conversationapp.ErrConversationNotFound):
		code = http.StatusNotFound
	case errors.Is(err, groupapp.ErrConcurrentUpdate), errors.Is(err, groupapp.ErrGroupFull):
		code = http.StatusConflict
	default:
		c.JSON(500, response.Error(500, "群聊操作失败，请稍后重试"))
		return
	}
	c.JSON(code, response.Error(code, err.Error()))
}

func (rh *Handler) Leave(c *gin.Context) {
	actor, id, ok := managementIDs(c)
	if !ok {
		return
	}
	result(c, nil, rh.groupApp.Leave(c.Request.Context(), actor, id))
}
func (rh *Handler) Kick(c *gin.Context) {
	actor, id, ok := managementIDs(c)
	if !ok {
		return
	}
	target := c.Param("userId")
	if !validID(target) {
		c.JSON(400, response.Error(400, "用户 ID 无效"))
		return
	}
	result(c, nil, rh.groupApp.Kick(c.Request.Context(), actor, id, target))
}
func (rh *Handler) Dissolve(c *gin.Context) {
	actor, id, ok := managementIDs(c)
	if !ok {
		return
	}
	result(c, nil, rh.groupApp.Dissolve(c.Request.Context(), actor, id))
}
func (rh *Handler) Members(c *gin.Context) {
	actor, id, ok := managementIDs(c)
	if !ok {
		return
	}
	rows, err := rh.groupApp.Members(c.Request.Context(), actor, id)
	result(c, rows, err)
}
func (rh *Handler) Rename(c *gin.Context) {
	actor, id, ok := managementIDs(c)
	if !ok {
		return
	}
	var req struct {
		GroupName string `json:"groupName"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, response.Error(400, "群名无效"))
		return
	}
	result(c, nil, rh.groupApp.Rename(c.Request.Context(), actor, id, req.GroupName))
}
