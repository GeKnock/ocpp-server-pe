
--OCPP version

local WEBSOCKET_SERVER = {}
local socket = require("socket")
local sha1 = require("sha1")
local base64 = require("base64")

local GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

local MAX_SEND_QUEUE = 256
local WORKER_COUNT = 16
local SELECT_CHUNK_SIZE = 512

local read_wait = {}
local send_wait = {}
local timers = {}
local clients = {}
local incoming_queue = {}
local incoming_head = 1
local incoming_tail = 0
local worker_wait = {}

local server = nil
local seq_server = {server}

WEBSOCKET_SERVER.CHARGE_STATION = {}

WEBSOCKET_SERVER.APPLICATION = {
    ["REGC"] = function(chstation, rfid)
        local d = os.date("%Y-%m-%dT%H:%M:%SZ")
        if WEBSOCKET_SERVER.CHARGE_STATION[chstation] then
            WEBSOCKET_SERVER.CHARGE_STATION[chstation].localAuthList[rfid] = {
                status = "Ready",
                expiryDate = d
            }
            return tostring("[ 2, {status: 'Accepted', date: " .. d .. " } ]")
        else
            return tostring("[ 3, { status: 'Denied', date: " .. d .. " } ]")
        end
    end,
    ["GREG"] = function(rfid)
        for k, v in pairs(WEBSOCKET_SERVER.CHARGE_STATION) do
            if v.localAuthList[rfid] then
                return tostring("[ 2, { " .. "status: 'Accepted', chstation: " .. tostring(k) .. "} ]")
            end
        end
        return tostring("[ 3, { " .. "status: 'Denied', chstation: " .. "Not Access" .. "} ]")
    end,
    ["RSTC"] = function(rfid, connector)
        local d = os.date("%Y-%m-%dT%H:%M:%SZ")
        for k, v in pairs(WEBSOCKET_SERVER.CHARGE_STATION) do
            if v.localAuthList[rfid] then
                local conn = v["connectors"][tonumber(connector)]
                if conn["status"] == "Available" then
                    conn.meterValues = {
                        voltage = 200.6,
                        current = 30.0,
                        power = 17121,
                        soc = 87
                    }
                    conn.transaction = {
                        transactionId = 104853332,
                        idTag = tostring(k),
                        startTime = tostring(d),
                        meterStart = 154200,
                        meterCurrent = 161500
                    }
                    conn.status = "Charging"
                    return tostring("[ 2, { " .. "status: 'Accepted', chstation: " .. tostring(k) .. "} ]")
                end
            end
        end
        return tostring("[ 3, { " .. "status: 'Denied', s: " .. "NULL" .. "} ]")
    end,
    ["RSSC"] = function(rfid, connector)
        local d = os.date("%Y-%m-%dT%H:%M:%SZ")
        for k, v in pairs(WEBSOCKET_SERVER.CHARGE_STATION) do
            if v.localAuthList[rfid] then
                local conn = v.connectors[tonumber(connector)]
                print(conn)
                if conn.status == "Charging" then
                    conn.meterValues = {
                        voltage = 0.0,
                        current = 0.0,
                        power = 0,
                        soc = nil
                    }
                    conn.transaction = {}
                    conn.status = "Available"
                    return tostring("[ 2, { " .. "status: 'Accepted', chstation: " .. tostring(k) .. "} ]")
                elseif conn.status == "Available" then
                    return tostring("[ 2, { " .. "status: 'Reject', chstation: " .. tostring(k) .. ", status: Ready Aviable " .. "} ]")
                end
            end
        end
        return tostring("[ 3, { " .. "status: 'Denied', s: " .. "NULL" .. "} ]")
    end,
    ["GETP"] = function(rfid, nameparam)
        for k, v in pairs(WEBSOCKET_SERVER.CHARGE_STATION) do
            if v.localAuthList[rfid] then
                for i, n in pairs(v) do
                    if nameparam == i then
                        return tostring("[ 2, { " .. "status: 'Accepted', " .. tostring(nameparam) .. ": " ..
                                            tostring(n) .. "} ]")
                    end
                end
            end
        end
        return tostring("[ 3, { " .. "status: 'Denied', s: " .. "NULL" .. "} ]")
    end
}

local function queue_new()
    return {
        head = 1,
        tail = 0,
        data = {}
    }
end

local function queue_push(q, val)
    q.tail = q.tail + 1
    q.data[q.tail] = val
end

local function queue_pop(q)
    if q.head > q.tail then
        return nil
    end
    local val = q.data[q.head]
    q.data[q.head] = nil
    q.head = q.head + 1
    if q.head > q.tail then
        q.head = 1
        q.tail = 0
    end
    return val
end

local function queue_size(q)
    return q.tail - q.head + 1
end

local function split(str, sep)
    local result = {}
    for part in string.gmatch(str, "([^" .. sep .. "]+)") do
        table.insert(result, part)
    end
    return result
end

function WEBSOCKET_SERVER.async_receive(client, pattern)
    local buf = ""
    while true do
        local data, err, partial = client:receive(pattern)
        if data then
            return buf .. data
        elseif err == "timeout" then
            if partial and #partial > 0 then
                buf = buf .. partial
                if type(pattern) == "number" then
                    pattern = pattern - #partial
                end
            end
            read_wait[client] = coroutine.running()
            coroutine.yield()
        else
            return nil, err
        end
    end
end

function WEBSOCKET_SERVER.async_send(client, data)
    local total = #data
    local sent = 0
    while sent < total do
        local last, err, last_err = client:send(data, sent + 1)
        if last then
            sent = last
        elseif err == "timeout" then
            sent = last_err
            send_wait[client] = coroutine.running()
            coroutine.yield()
        else
            return nil, err
        end
    end
    return true
end

function WEBSOCKET_SERVER.async_sleep(sec)
    local co = coroutine.running()
    timers[#timers + 1] = {
        wakeup = socket.gettime() + sec,
        co = co
    }
    coroutine.yield()
end

function WEBSOCKET_SERVER.spawn(fn, ...)
    local co = coroutine.create(fn)
    local ok, err = coroutine.resume(co, ...)
    if not ok then
        print("Error to coroutine task :", err)
    end
    return co
end

function WEBSOCKET_SERVER.encode_frame(msg)
    local len = #msg
    local header = string.char(0x81)
    if len <= 125 then
        header = header .. string.char(len)
    elseif len <= 65535 then
        header = header .. string.char(126, (len >> 8) & 0xFF, len & 0xFF)
    else
        error("This Message has big length")
    end
    return header .. msg
end

function WEBSOCKET_SERVER.decode_frame(client)
    local hdr, err = WEBSOCKET_SERVER.async_receive(client, 2)
    if not hdr then
        return nil, err
    end

    local b1, b2 = hdr:byte(1, 2)
    local opcode = b1 & 0x0F
    if opcode == 0x8 then
        return nil, "closed"
    end

    local masked = (b2 & 0x80) ~= 0
    local len = b2 & 0x7F

    if len == 126 then
        local ext, ext_err = WEBSOCKET_SERVER.async_receive(client, 2)
        if not ext then
            return nil, ext_err
        end
        len = (ext:byte(1) << 8) | ext:byte(2)
    elseif len == 127 then
        return nil, "too big"
    end

    local mask = "\0\0\0\0"
    if masked then
        local m_err
        mask, m_err = WEBSOCKET_SERVER.async_receive(client, 4)
        if not mask then
            return nil, m_err
        end
    end

    local payload = ""
    if len > 0 then
        local p_err
        payload, p_err = WEBSOCKET_SERVER.async_receive(client, len)
        if not payload then
            return nil, p_err
        end
    end

    local out = {}
    for i = 1, #payload do
        local m = mask:byte(((i - 1) % 4) + 1)
        out[i] = string.char(payload:byte(i) ~ m)
    end
    return table.concat(out)
end

function WEBSOCKET_SERVER.enqueue_send(client, raw_msg)
    local state = clients[client]
    if not state or not state.alive then
        return false
    end

    if queue_size(state.send_q) >= MAX_SEND_QUEUE then
        WEBSOCKET_SERVER.disconnect_client(client, "send queue overflow")
        return false
    end

    queue_push(state.send_q, WEBSOCKET_SERVER.encode_frame(raw_msg))

    if state.writer_sleeping and state.writer_co then
        state.writer_sleeping = false
        coroutine.resume(state.writer_co)
    end
    return true
end

function WEBSOCKET_SERVER.disconnect_client(client, reason)
    local state = clients[client]
    if not state or not state.alive then
        return
    end

    state.alive = false
    clients[client] = nil
    read_wait[client] = nil
    send_wait[client] = nil

    if state.writer_sleeping and state.writer_co then
        state.writer_sleeping = false
        coroutine.resume(state.writer_co)
    end

    client:close()
    if reason then
        print("Client disconnect:", reason)
    end
end

local function client_writer_loop(client, state)
    while state.alive do
        local frame = queue_pop(state.send_q)
        if frame then
            local ok, err = WEBSOCKET_SERVER.async_send(client, frame)
            if not ok then
                WEBSOCKET_SERVER.disconnect_client(client, err)
                break
            end
        else
            state.writer_sleeping = true
            coroutine.yield()
        end
    end
end

local function incoming_worker_loop()
    while true do
        if incoming_head <= incoming_tail then
            local task = incoming_queue[incoming_head]
            incoming_queue[incoming_head] = nil
            incoming_head = incoming_head + 1
            if incoming_head > incoming_tail then
                incoming_head = 1
                incoming_tail = 0
            end

            local handler = task.ocppmsg
            if handler then
                WEBSOCKET_SERVER.enqueue_send(task.client, tostring(task.ocppmsg))
            end
        else
            local co = coroutine.running()
            worker_wait[#worker_wait + 1] = co
            coroutine.yield()
        end
    end
end

local function push_incoming_task(client, ocppmsg)
    incoming_tail = incoming_tail + 1
    incoming_queue[incoming_tail] = {
        client = client,
        ocppmsg = ocppmsg
    }
    local w_co = table.remove(worker_wait)
    if w_co then
        coroutine.resume(w_co)
    end
end

function WEBSOCKET_SERVER.handle_client(client)
    client:settimeout(0)
    client:setoption("tcp-nodelay", true)

    local key
    local acc_token
    local name_used

    local subproto

    while true do
        local line, err = WEBSOCKET_SERVER.async_receive(client, "*l")
        if err or not line or line == "" then
            break
        end
        local name, value = line:match("^([^:]+):%s*(.-)%s*$")
        if name and name:lower() == "sec-websocket-key" then
            key = value
        elseif name and name:lower() == "sec-websocket-protocol" then
            subproto = value
            print(value)
        end
    end

    if not key then
        print("cli close")
        client:close()
        return
    end

    local raw_hash = sha1.binary(key .. GUID)
    local accept_key = base64.encode(raw_hash)
    local handshake = "HTTP/1.1 101 Switching Protocols\r\n" ..
                  "Upgrade: websocket\r\n" ..
                  "Connection: Upgrade\r\n" ..
                  "Sec-WebSocket-Accept: " .. accept_key .. "\r\n" ..
                  (subproto and ("Sec-WebSocket-Protocol: " .. subproto .. "\r\n") or "") ..
                  "\r\n"

    local ok, hs_err = WEBSOCKET_SERVER.async_send(client, handshake)
    if not ok then
        print("send close")
        client:close()
        return
    end

    local state = {
        alive = true,
        send_q = queue_new(),
        writer_sleeping = false,
        writer_co = nil,
        access_token = acc_token,
        name_used = name_used
    }
    clients[client] = state
    state.writer_co = WEBSOCKET_SERVER.spawn(client_writer_loop, client, state)

    while state.alive do
        local msg, err = WEBSOCKET_SERVER.decode_frame(client)
        if not msg then
            print("msg close", err)
            WEBSOCKET_SERVER.disconnect_client(client, err)
            break
        end

        if msg:sub(1, 1) == "[" and msg:sub(#msg, #msg) == "]" then
            local repairmsg = msg:sub(1, #msg)
            print(repairmsg)
            push_incoming_task(client, repairmsg) --table.unpack(split(repairmsg, ":"))
        end
    end
end

local function start_global_pinger()
    WEBSOCKET_SERVER.spawn(function()
        while true do
            WEBSOCKET_SERVER.async_sleep(1)
            for client, state in pairs(clients) do
                if state.alive then
                    -- WEBSOCKET_SERVER.enqueue_send(client, tostring( os.clock() ))
                end
            end
        end
    end)
end

local function poll_sockets(r_list, s_list, timeout)
    local total_r, total_s = #r_list, #s_list
    if total_r <= SELECT_CHUNK_SIZE and total_s <= SELECT_CHUNK_SIZE then
        return socket.select(r_list, s_list, timeout)
    end
    local ready_r, ready_s = {}, {}
    local max_len = math.max(total_r, total_s)
    for offset = 1, max_len, SELECT_CHUNK_SIZE do
        local r_chunk, s_chunk = {}, {}
        for i = offset, math.min(offset + SELECT_CHUNK_SIZE - 1, total_r) do
            r_chunk[#r_chunk + 1] = r_list[i]
        end
        for i = offset, math.min(offset + SELECT_CHUNK_SIZE - 1, total_s) do
            s_chunk[#s_chunk + 1] = s_list[i]
        end
        local rr, rs = socket.select(r_chunk, s_chunk, 0)
        if rr then
            for _, sock in ipairs(rr) do
                ready_r[#ready_r + 1] = sock
            end
        end
        if rs then
            for _, sock in ipairs(rs) do
                ready_s[#ready_s + 1] = sock
            end
        end
    end
    return ready_r, ready_s
end

function WEBSOCKET_SERVER.loopbackWebSocket()
    print("OCPP SERVER WSS:// STARTED")
    while true do
        local r_list, s_list = {}, {}
        for sock in pairs(read_wait) do
            r_list[#r_list + 1] = sock
        end
        for sock in pairs(send_wait) do
            s_list[#s_list + 1] = sock
        end
        local now = socket.gettime()
        local min_timeout = nil
        for _, t in ipairs(timers) do
            local diff = math.max(0, t.wakeup - now)
            if not min_timeout or diff < min_timeout then
                min_timeout = diff
            end
        end
        if incoming_head <= incoming_tail then
            min_timeout = 0
        end
        local ready_r, ready_s = poll_sockets(r_list, s_list, min_timeout)
        if ready_r then
            for _, sock in ipairs(ready_r) do
                local co = read_wait[sock]
                if co then
                    read_wait[sock] = nil
                    coroutine.resume(co)
                end
            end
        end
        if ready_s then
            for _, sock in ipairs(ready_s) do
                local co = send_wait[sock]
                if co then
                    send_wait[sock] = nil
                    coroutine.resume(co)
                end
            end
        end
        now = socket.gettime()
        for i = #timers, 1, -1 do
            if timers[i].wakeup <= now then
                local co = timers[i].co
                table.remove(timers, i)
                coroutine.resume(co)
            end
        end
    end
end

function WEBSOCKET_SERVER.Initialization(ipaddr, port)
    server = assert(socket.bind(ipaddr, port))
    server:settimeout(0)
    print("Server start successful:", server)
    for _ = 1, WORKER_COUNT do
        WEBSOCKET_SERVER.spawn(incoming_worker_loop)
    end
    start_global_pinger()
    WEBSOCKET_SERVER.spawn(function()
        while true do
            WEBSOCKET_SERVER.async_sleep(10)
            local count = 0
            for _ in pairs(clients) do
                count = count + 1
            end
            print(string.format("[%s:%s] Active client: %d | Sequence Task: %d", ipaddr, port, count,
                incoming_tail - incoming_head + 1))
        end
    end)
    WEBSOCKET_SERVER.spawn(function()
        while true do
            local client, err = server:accept()
            if client then
                WEBSOCKET_SERVER.spawn(WEBSOCKET_SERVER.handle_client, client)
            elseif err == "timeout" then
                read_wait[server] = coroutine.running()
                coroutine.yield()
            else
                print("Error accept:", err)
            end
        end
    end)
    WEBSOCKET_SERVER.loopbackWebSocket()
end

return WEBSOCKET_SERVER
