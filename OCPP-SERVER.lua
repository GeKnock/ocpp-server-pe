
local WEBSOCKET = require("wsocpp")

local OCPP_SERVER = WEBSOCKET.Initialization("127.0.0.1", 8081)

--default socket://127.0.0.1:8081/