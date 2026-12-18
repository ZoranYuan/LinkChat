package friend

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	friendapp "IM_backend/core/application/friend"
	"IM_backend/core/interfaces/http/response"
)

type Handler struct {
	app *friendapp.FriendApplication
}

func NewHandler(app *friendapp.FriendApplication) *Handler {
	return &Handler{
		app: app,
	}
}

func (fh *Handler) DeleteFriend(c *gin.Context) {
	userID := c.GetString("userId")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, response.Error(http.StatusUnauthorized, "登录过期"))
		return
	}
	err := fh.app.DeleteFriend(c.Request.Context(), userID, c.Param("friendId"))
	switch {
	case err == nil:
		c.JSON(http.StatusOK, response.Success(nil))
	case errors.Is(err, friendapp.ErrInvalidFriendID):
		c.JSON(http.StatusBadRequest, response.Error(http.StatusBadRequest, err.Error()))
	case errors.Is(err, friendapp.ErrRelationConflict):
		c.JSON(http.StatusConflict, response.Error(http.StatusConflict, "好友关系异常，请刷新后重试"))
	default:
		c.JSON(http.StatusInternalServerError, response.Error(http.StatusInternalServerError, "删除好友失败，请稍后重试"))
	}
}

func (fh *Handler) GetFriendList(c *gin.Context) {
	userID := c.GetString("userId")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, response.Error(http.StatusUnauthorized, "登录过期"))
		return
	}

	friendListApp, err := fh.app.GetUserFriendList(userID)

	if err != nil {
		c.JSON(http.StatusInternalServerError, response.Error(http.StatusInternalServerError, "网络错误"))
		return
	}

	c.JSON(http.StatusOK, response.Success(toFriendListResponse(friendListApp)))
}
