import Foundation
import Darwin

final class Flip7Server {
    static let shared = Flip7Server()
    private let port: UInt16 = 8000
    private let lock = NSLock()
    private var serverSocket: Int32 = -1
    private var running = false
    private var rooms: [String: Room] = [:]
    private var discoveredRooms: [String: (TimeInterval, [String: Any])] = [:]

    struct Card {
        let id: Int
        let type: String
        let value: Int
        let modType: String
        let actionType: String
        let key: String
        let label: String

        func toDict() -> [String: Any] {
            var d: [String: Any] = ["id": id, "type": type, "value": value, "key": key, "label": label]
            if !modType.isEmpty { d["modType"] = modType }
            if !actionType.isEmpty { d["actionType"] = actionType }
            return d
        }
    }

    final class Player {
        let id: String
        let name: String
        let isBot: Bool
        var totalScore: Int = 0
        var numbers: [Card] = []
        var modifiers: [Card] = []
        var hasSecondChance: Bool = false
        var secondChanceCard: Card? = nil
        var status: String = "active"
        var lastCardId: Int? = nil

        init(id: String, name: String, isBot: Bool) {
            self.id = id; self.name = name; self.isBot = isBot
        }
    }

    struct PendingAction {
        let actorId: String
        let card: Card
        let actionMode: String
        let eligibleIds: [String]
        let desc: String
    }

    struct VoicePeer {
        var name: String
        var muted: Bool
        var lastSeen: TimeInterval
    }

    struct VoiceChunk {
        let id: Int
        let from: String
        let name: String
        let sr: Int
        let pcm: String
        let ts: TimeInterval
    }

    final class Room {
        let code: String
        let roomName: String
        let hostId: String
        let targetScore: Int
        let maxPlayers: Int
        var phase: String = "waiting"
        var round: Int = 1
        var dealerIndex: Int = 0
        var currentPlayerIndex: Int = 0
        var deck: [Card] = []
        var discard: [Card] = []
        var players: [Player] = []
        var pendingAction: PendingAction? = nil
        var dealQueue: [Int] = []
        var queuedActions: [(String, Card)] = []
        var logs: [String] = []
        var events: [[String: Any]] = []
        var nextEventId: Int = 0
        var chat: [[String: Any]] = []
        var nextChatId: Int = 0
        var voicePeers: [String: VoicePeer] = [:]
        var voiceChunks: [VoiceChunk] = []
        var nextVoiceChunkId: Int = 0
        var liveMessage: String = "في انتظار دخول صحابك للروم..."
        var lastRoundSummary: [[String: Any]]? = nil
        var championName: String? = nil
        var version: Int = 1
        var nextPid: Int = 2

        init(code: String, roomName: String, hostId: String, targetScore: Int, maxPlayers: Int) {
            self.code = code; self.roomName = roomName; self.hostId = hostId
            self.targetScore = targetScore; self.maxPlayers = maxPlayers
        }
    }

    // MARK: - Network IP Detection
    func getLanIp() -> String {
        var address = "172.20.10.1" // iOS Hotspot default fallback
        var ifaddr: UnsafeMutablePointer<ifaddrs>?
        if getifaddrs(&ifaddr) == 0, let first = ifaddr {
            defer { freeifaddrs(first) }
            var ptr: UnsafeMutablePointer<ifaddrs>? = first
            var fallback: String?
            while let cur = ptr {
                let flags = Int32(cur.pointee.ifa_flags)
                let up = (flags & (IFF_UP | IFF_RUNNING)) == (IFF_UP | IFF_RUNNING)
                let loopback = (flags & IFF_LOOPBACK) == IFF_LOOPBACK
                if up && !loopback, let addr = cur.pointee.ifa_addr, addr.pointee.sa_family == UInt8(AF_INET) {
                    var hostname = [CChar](repeating: 0, count: Int(NI_MAXHOST))
                    if getnameinfo(addr, socklen_t(addr.pointee.sa_len), &hostname, socklen_t(hostname.count), nil, 0, NI_NUMERICHOST) == 0 {
                        let ip = String(cString: hostname)
                        let iface = String(cString: cur.pointee.ifa_name)
                        if iface == "en0" || iface.hasPrefix("bridge") {
                            return ip
                        }
                        if ip.hasPrefix("192.168.") || ip.hasPrefix("172.20.") {
                            fallback = ip
                        } else if fallback == nil {
                            fallback = ip
                        }
                    }
                }
                ptr = cur.pointee.ifa_next
            }
            if let fb = fallback { address = fb }
        }
        return address
    }

    // MARK: - Start TCP + UDP Servers
    func start() {
        if running { return }
        running = true
        DispatchQueue.global(qos: .userInitiated).async { [weak self] in
            self?.runTcpServer()
        }
        startDiscovery()
    }

    private func runTcpServer() {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        guard fd >= 0 else { return }
        serverSocket = fd

        var yes: Int32 = 1
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, socklen_t(MemoryLayout<Int32>.size))

        var addr = sockaddr_in()
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_port = port.bigEndian
        addr.sin_addr = in_addr(s_addr: INADDR_ANY)

        let bindRes = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                bind(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bindRes == 0, listen(fd, 32) == 0 else {
            close(fd)
            return
        }

        while running {
            var clientAddr = sockaddr_in()
            var clientLen = socklen_t(MemoryLayout<sockaddr_in>.size)
            let clientFd = withUnsafeMutablePointer(to: &clientAddr) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    accept(fd, $0, &clientLen)
                }
            }
            if clientFd >= 0 {
                var noSigPipe: Int32 = 1
                setsockopt(clientFd, SOL_SOCKET, SO_NOSIGPIPE, &noSigPipe, socklen_t(MemoryLayout<Int32>.size))
                DispatchQueue.global(qos: .userInitiated).async { [weak self] in
                    self?.handleClient(clientFd)
                }
            }
        }
    }

    private func startDiscovery() {
        // UDP Listener on port 8001
        DispatchQueue.global(qos: .background).async { [weak self] in
            guard let self = self else { return }
            let fd = socket(AF_INET, SOCK_DGRAM, 0)
            guard fd >= 0 else { return }
            var yes: Int32 = 1
            setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, socklen_t(MemoryLayout<Int32>.size))
            setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, socklen_t(MemoryLayout<Int32>.size))
            setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, socklen_t(MemoryLayout<Int32>.size))

            var addr = sockaddr_in()
            addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
            addr.sin_family = sa_family_t(AF_INET)
            addr.sin_port = UInt16(8001).bigEndian
            addr.sin_addr = in_addr(s_addr: INADDR_ANY)

            let bound = withUnsafePointer(to: &addr) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    bind(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
                }
            }
            guard bound == 0 else { close(fd); return }

            var buf = [UInt8](repeating: 0, count: 2048)
            while self.running {
                var senderAddr = sockaddr_in()
                var senderLen = socklen_t(MemoryLayout<sockaddr_in>.size)
                let n = withUnsafeMutablePointer(to: &senderAddr) {
                    $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                        recvfrom(fd, &buf, buf.count, 0, $0, &senderLen)
                    }
                }
                if n > 0 {
                    let data = Data(buf[0..<n])
                    if var obj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any],
                       (obj["type"] as? String) == "flip7_room",
                       let code = obj["code"] as? String {
                        var ipBuf = [CChar](repeating: 0, count: Int(INET_ADDRSTRLEN))
                        var inAddr = senderAddr.sin_addr
                        inet_ntop(AF_INET, &inAddr, &ipBuf, socklen_t(INET_ADDRSTRLEN))
                        let senderIp = String(cString: ipBuf)
                        let myIp = self.getLanIp()
                        if senderIp != myIp && senderIp != "127.0.0.1" {
                            obj["url"] = "http://\(senderIp):\(self.port)"
                            self.lock.lock()
                            self.discoveredRooms["\(senderIp):\(code)"] = (Date().timeIntervalSince1970, obj)
                            self.lock.unlock()
                        }
                    }
                }
            }
            close(fd)
        }

        // UDP Broadcaster every 1.2s
        DispatchQueue.global(qos: .background).async { [weak self] in
            guard let self = self else { return }
            while self.running {
                let myIp = self.getLanIp()
                self.lock.lock()
                let payloads: [Data] = self.rooms.values.filter { $0.phase == "waiting" }.compactMap { r in
                    let obj: [String: Any] = [
                        "type": "flip7_room",
                        "code": r.code,
                        "roomName": r.roomName,
                        "hostName": r.players.first?.name ?? "المضيف",
                        "players": r.players.count,
                        "maxPlayers": r.maxPlayers,
                        "url": "http://\(myIp):\(self.port)"
                    ]
                    return try? JSONSerialization.data(withJSONObject: obj)
                }
                self.lock.unlock()

                if !payloads.isEmpty {
                    let fd = socket(AF_INET, SOCK_DGRAM, 0)
                    if fd >= 0 {
                        var yes: Int32 = 1
                        setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, socklen_t(MemoryLayout<Int32>.size))
                        var targets = ["255.255.255.255"]
                        let parts = myIp.split(separator: ".")
                        if parts.count == 4 { targets.append("\(parts[0]).\(parts[1]).\(parts[2]).255") }
                        for p in payloads {
                            for t in targets {
                                var dst = sockaddr_in()
                                dst.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
                                dst.sin_family = sa_family_t(AF_INET)
                                dst.sin_port = UInt16(8001).bigEndian
                                inet_pton(AF_INET, t, &dst.sin_addr)
                                _ = p.withUnsafeBytes { raw in
                                    withUnsafePointer(to: &dst) {
                                        $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                                            sendto(fd, raw.baseAddress, p.count, 0, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
                                        }
                                    }
                                }
                            }
                        }
                        close(fd)
                    }
                }
                Thread.sleep(forTimeInterval: 1.2)
            }
        }
    }

    // MARK: - HTTP Request Parser & Router
    private func handleClient(_ fd: Int32) {
        defer { close(fd) }
        var data = Data()
        var buf = [UInt8](repeating: 0, count: 4096)
        let sep = Data("\r\n\r\n".utf8)
        var headerRange: Range<Data.Index>? = nil

        while headerRange == nil {
            let n = recv(fd, &buf, buf.count, 0)
            if n <= 0 { return }
            data.append(buf, count: n)
            headerRange = data.range(of: sep)
            if data.count > 65536 { return }
        }

        guard let hRange = headerRange,
              let headerStr = String(data: data[..<hRange.lowerBound], encoding: .utf8) else { return }
        let lines = headerStr.components(separatedBy: "\r\n")
        guard let reqLine = lines.first else { return }
        let parts = reqLine.split(separator: " ")
        guard parts.count >= 2 else { return }
        let method = String(parts[0])
        let fullTarget = String(parts[1])

        var contentLength = 0
        var rangeHeader: String? = nil
        for line in lines.dropFirst() {
            let lower = line.lowercased()
            if lower.hasPrefix("content-length:") {
                contentLength = Int(line.split(separator: ":").last?.trimmingCharacters(in: .whitespaces) ?? "0") ?? 0
            } else if lower.hasPrefix("range:") {
                if let colonIdx = line.firstIndex(of: ":") {
                    rangeHeader = String(line[line.index(after: colonIdx)...]).trimmingCharacters(in: .whitespaces)
                }
            }
        }

        var bodyData = Data(data[hRange.upperBound...])
        while bodyData.count < contentLength {
            let n = recv(fd, &buf, min(buf.count, contentLength - bodyData.count), 0)
            if n <= 0 { break }
            bodyData.append(buf, count: n)
        }

        let comps = URLComponents(string: "http://localhost\(fullTarget)")
        let path = comps?.path ?? "/"
        var query: [String: String] = [:]
        comps?.queryItems?.forEach { query[$0.name] = $0.value ?? "" }

        if method == "GET" {
            if path == "/" || path == "/index.html" {
                if let url = Bundle.main.url(forResource: "index", withExtension: "html", subdirectory: "WebAssets"),
                   let htmlData = try? Data(contentsOf: url) {
                    sendResponse(fd, status: "200 OK", contentType: "text/html; charset=utf-8", body: htmlData)
                    return
                }
            }
            if path == "/rules_video.mp4" {
                if let url = Bundle.main.url(forResource: "rules_video", withExtension: "mp4", subdirectory: "WebAssets") {
                    sendVideoFile(fd, fileURL: url, rangeHeader: rangeHeader)
                    return
                }
                sendJson(fd, status: "404 Not Found", obj: ["error": "Video not found"])
                return
            }
            if path.hasPrefix("/audio/") {
                let rawName = String(path.dropFirst("/audio/".count)).removingPercentEncoding ?? ""
                let base = (rawName as NSString).deletingPathExtension
                let ext = (rawName as NSString).pathExtension
                if let url = Bundle.main.url(forResource: base, withExtension: ext, subdirectory: "WebAssets/audio"),
                   let mp3Data = try? Data(contentsOf: url) {
                    sendResponse(fd, status: "200 OK", contentType: "audio/mpeg", body: mp3Data)
                    return
                }
                sendJson(fd, status: "404 Not Found", obj: ["error": "Audio not found"])
                return
            }
            if path == "/api/info" {
                sendJson(fd, obj: ["lanUrl": "http://\(getLanIp()):\(port)", "port": Int(port)])
                return
            }
            if path == "/api/discover" {
                lock.lock()
                let now = Date().timeIntervalSince1970
                discoveredRooms = discoveredRooms.filter { now - $0.value.0 <= 6.0 }
                let arr = discoveredRooms.values.map { $0.1 }
                lock.unlock()
                sendJson(fd, obj: ["rooms": arr])
                return
            }
            if path == "/api/voice/chunks" {
                let code = (query["code"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (query["playerId"] ?? "").trimmingCharacters(in: .whitespaces)
                let since = Int(query["since"] ?? "0") ?? 0
                lock.lock()
                defer { lock.unlock() }
                guard let room = rooms[code] else {
                    sendJson(fd, status: "404 Not Found", obj: ["error": "الروم مش موجودة."])
                    return
                }
                guard room.players.contains(where: { $0.id == pid }) else {
                    sendJson(fd, status: "403 Forbidden", obj: ["error": "غير مصرح لك بالوصول لصوت هذه الروم."])
                    return
                }
                cleanupVoicePeers(room)
                let now = Date().timeIntervalSince1970
                if var peer = room.voicePeers[pid] {
                    peer.lastSeen = now
                    room.voicePeers[pid] = peer
                }
                room.voiceChunks = room.voiceChunks.filter { now - $0.ts <= 6.0 }
                if room.voiceChunks.count > 80 {
                    room.voiceChunks = Array(room.voiceChunks.suffix(80))
                }
                let outChunks: [[String: Any]] = room.voiceChunks.compactMap { c in
                    guard c.id > since && c.from != pid else { return nil }
                    return ["id": c.id, "from": c.from, "name": c.name, "sr": c.sr, "pcm": c.pcm]
                }
                let peersOut: [[String: Any]] = room.voicePeers.map { (k, v) in
                    ["id": k, "name": v.name, "muted": v.muted]
                }
                sendJson(fd, obj: ["chunks": outChunks, "latestId": room.nextVoiceChunkId, "voicePeers": peersOut])
                return
            }
            if path == "/api/state" {
                let code = (query["room"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (query["player"] ?? "").trimmingCharacters(in: .whitespaces)
                lock.lock()
                defer { lock.unlock() }
                guard let room = rooms[code] else {
                    sendJson(fd, obj: ["closed": true])
                    return
                }
                if !pid.isEmpty && !room.players.contains(where: { $0.id == pid }) {
                    sendJson(fd, obj: ["kicked": true])
                    return
                }
                sendJson(fd, obj: serializeRoom(room))
                return
            }
            sendJson(fd, status: "404 Not Found", obj: ["error": "Not found"])
            return
        }

        if method == "POST" {
            let body = ((try? JSONSerialization.jsonObject(with: bodyData)) as? [String: Any]) ?? [:]
            lock.lock()
            defer { lock.unlock() }

            switch path {
            case "/api/create":
                let pName = String(((body["playerName"] as? String) ?? "المضيف").trimmingCharacters(in: .whitespaces).prefix(18))
                let finalName = pName.isEmpty ? "المضيف" : pName
                let rName = String(((body["roomName"] as? String) ?? "سهرة 7MOMEN").trimmingCharacters(in: .whitespaces).prefix(28))
                let finalRoom = rName.isEmpty ? "سهرة 7MOMEN" : rName
                let target = (body["targetScore"] as? Int) ?? 200
                let maxP = max(2, min(18, (body["maxPlayers"] as? Int) ?? 6))
                var code = String(Int.random(in: 1000...9999))
                while rooms[code] != nil { code = String(Int.random(in: 1000...9999)) }
                let room = Room(code: code, roomName: finalRoom, hostId: "p1", targetScore: target, maxPlayers: maxP)
                room.players.append(Player(id: "p1", name: finalName, isBot: false))
                room.logs.append("تم إنشاء الروم \(code) بواسطة \(finalName).")
                rooms[code] = room
                sendJson(fd, obj: ["playerId": "p1", "room": serializeRoom(room)])
                return

            case "/api/join":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pName = String(((body["playerName"] as? String) ?? "لاعب").trimmingCharacters(in: .whitespaces).prefix(18))
                let finalName = pName.isEmpty ? "لاعب" : pName
                guard let room = rooms[code] else {
                    sendJson(fd, status: "404 Not Found", obj: ["error": "كود الروم غلط أو مش موجود."]); return
                }
                if room.phase != "waiting" {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "الجيم بدأ بالفعل في الروم دي."]); return
                }
                if room.players.count >= room.maxPlayers {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "الروم اكتملت."]); return
                }
                let pid = "p\(room.nextPid)"; room.nextPid += 1
                room.players.append(Player(id: pid, name: finalName, isBot: false))
                addLog(room, "انضم \(finalName) للروم.")
                room.version += 1
                sendJson(fd, obj: ["playerId": pid, "room": serializeRoom(room)])
                return

            case "/api/add_bot":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                guard let room = rooms[code], room.hostId == pid, room.phase == "waiting" else {
                    sendJson(fd, status: "403 Forbidden", obj: ["error": "غير مسموح."]); return
                }
                if room.players.count >= room.maxPlayers {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "الروم ممتلئة."]); return
                }
                let bid = "p\(room.nextPid)"; room.nextPid += 1
                let bNum = room.players.filter { $0.isBot }.count + 1
                room.players.append(Player(id: bid, name: "بوت \(bNum)", isBot: true))
                room.version += 1
                sendJson(fd, obj: ["room": serializeRoom(room)])
                return

            case "/api/kick":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                let tid = (body["targetId"] as? String) ?? ""
                guard let room = rooms[code], room.hostId == pid else {
                    sendJson(fd, status: "403 Forbidden", obj: ["error": "المضيف بس اللي يقدر يشيل حد."]); return
                }
                if tid == room.hostId { sendJson(fd, status: "400 Bad Request", obj: ["error": "ماينفعش تشيل نفسك."]); return }
                guard let idx = room.players.firstIndex(where: { $0.id == tid }) else {
                    sendJson(fd, status: "404 Not Found", obj: ["error": "اللاعب مش موجود."]); return
                }
                let target = room.players[idx]
                room.discard.append(contentsOf: target.numbers)
                room.discard.append(contentsOf: target.modifiers)
                if let sc = target.secondChanceCard { room.discard.append(sc) }
                if room.pendingAction?.actorId == tid { room.pendingAction = nil }
                room.queuedActions.removeAll { $0.0 == tid }
                room.voicePeers.removeValue(forKey: tid)
                let wasCurrent = (idx == room.currentPlayerIndex)
                room.players.remove(at: idx)
                addLog(room, "🚫 تم إزالة \(target.name) من الروم بواسطة المضيف.")
                if !room.players.isEmpty {
                    if room.dealerIndex >= room.players.count { room.dealerIndex = 0 }
                    else if idx < room.dealerIndex { room.dealerIndex -= 1 }
                    if room.phase != "waiting" {
                        if idx < room.currentPlayerIndex { room.currentPlayerIndex -= 1 }
                        if room.currentPlayerIndex >= room.players.count { room.currentPlayerIndex = 0 }
                        if room.players.count < 2 && room.phase == "playing" { finishRound(room) }
                        else if wasCurrent && room.phase == "playing" {
                            if isRoundOver(room) { finishRound(room) }
                            else {
                                let nxt = findNextActive(room, room.currentPlayerIndex - 1)
                                if nxt == -1 { finishRound(room) } else { room.currentPlayerIndex = nxt; continueFlow(room) }
                            }
                        } else if room.phase == "playing" && isRoundOver(room) { finishRound(room) }
                    }
                }
                room.version += 1
                sendJson(fd, obj: ["room": serializeRoom(room)])
                return

            case "/api/close_room":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                guard let room = rooms[code] else { sendJson(fd, obj: ["closed": true]); return }
                guard room.hostId == pid else { sendJson(fd, status: "403 Forbidden", obj: ["error": "المضيف بس اللي يقدر يقفل الروم."]); return }
                rooms.removeValue(forKey: code)
                sendJson(fd, obj: ["closed": true])
                return

            case "/api/leave":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                guard let room = rooms[code] else { sendJson(fd, obj: ["left": true]); return }
                if room.hostId == pid {
                    rooms.removeValue(forKey: code)
                    sendJson(fd, obj: ["left": true, "closed": true])
                    return
                }
                if let idx = room.players.firstIndex(where: { $0.id == pid }) {
                    let target = room.players[idx]
                    room.discard.append(contentsOf: target.numbers)
                    room.discard.append(contentsOf: target.modifiers)
                    if let sc = target.secondChanceCard { room.discard.append(sc) }
                    if room.pendingAction?.actorId == pid { room.pendingAction = nil }
                    room.queuedActions.removeAll { $0.0 == pid }
                    room.voicePeers.removeValue(forKey: pid)
                    let wasCurrent = (idx == room.currentPlayerIndex)
                    room.players.remove(at: idx)
                    addLog(room, "🚪 \(target.name) غادر الروم.")
                    if !room.players.isEmpty {
                        if room.dealerIndex >= room.players.count { room.dealerIndex = 0 }
                        else if idx < room.dealerIndex { room.dealerIndex -= 1 }
                        if room.phase != "waiting" {
                            if idx < room.currentPlayerIndex { room.currentPlayerIndex -= 1 }
                            if room.currentPlayerIndex >= room.players.count { room.currentPlayerIndex = 0 }
                            if room.players.count < 2 && room.phase == "playing" { finishRound(room) }
                            else if wasCurrent && room.phase == "playing" {
                                if isRoundOver(room) { finishRound(room) }
                                else {
                                    let nxt = findNextActive(room, room.currentPlayerIndex - 1)
                                    if nxt == -1 { finishRound(room) } else { room.currentPlayerIndex = nxt; continueFlow(room) }
                                }
                            } else if room.phase == "playing" && isRoundOver(room) { finishRound(room) }
                        }
                    }
                    room.version += 1
                }
                sendJson(fd, obj: ["left": true])
                return

            case "/api/chat":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                let text = String(((body["text"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines).prefix(240))
                guard let room = rooms[code] else { sendJson(fd, status: "404 Not Found", obj: ["error": "الروم مش موجودة."]); return }
                guard let sender = room.players.first(where: { $0.id == pid }), !text.isEmpty else {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "رسالة غير صالحة."]); return
                }
                var replyObj: Any = NSNull()
                if let rid = intFromAny(body["replyToId"]),
                   let orig = room.chat.first(where: { ($0["id"] as? Int) == rid }) {
                    let origText = (orig["text"] as? String) ?? ""
                    replyObj = [
                        "id": rid,
                        "senderName": (orig["senderName"] as? String) ?? "",
                        "text": String(origText.prefix(90))
                    ]
                }
                room.nextChatId += 1
                let df = DateFormatter()
                df.locale = Locale(identifier: "en_US_POSIX")
                df.dateFormat = "hh:mm a"
                room.chat.append([
                    "id": room.nextChatId,
                    "senderId": sender.id,
                    "senderName": sender.name,
                    "text": text,
                    "time": df.string(from: Date()),
                    "replyTo": replyObj,
                    "reactions": [String: [String]]()
                ])
                if room.chat.count > 80 { room.chat.removeFirst() }
                room.version += 1
                sendJson(fd, obj: ["room": serializeRoom(room)])
                return

            case "/api/chat_react":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                let emoji = String(((body["emoji"] as? String) ?? "").trimmingCharacters(in: .whitespacesAndNewlines).prefix(8))
                guard let room = rooms[code] else { sendJson(fd, status: "404 Not Found", obj: ["error": "الروم مش موجودة."]); return }
                guard room.players.contains(where: { $0.id == pid }), !emoji.isEmpty,
                      let mid = intFromAny(body["messageId"]) else {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "بيانات غير صالحة."]); return
                }
                guard let idx = room.chat.firstIndex(where: { ($0["id"] as? Int) == mid }) else {
                    sendJson(fd, status: "404 Not Found", obj: ["error": "الرسالة غير موجودة."]); return
                }
                var msg = room.chat[idx]
                var reacts = (msg["reactions"] as? [String: [String]]) ?? [:]
                var users = reacts[emoji] ?? []
                if let uIdx = users.firstIndex(of: pid) {
                    users.remove(at: uIdx)
                    if users.isEmpty { reacts.removeValue(forKey: emoji) } else { reacts[emoji] = users }
                } else {
                    users.append(pid)
                    reacts[emoji] = users
                }
                msg["reactions"] = reacts
                room.chat[idx] = msg
                room.version += 1
                sendJson(fd, obj: ["room": serializeRoom(room)])
                return

            case "/api/voice/join":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                let muted = (body["muted"] as? Bool) ?? false
                guard let room = rooms[code] else { sendJson(fd, status: "404 Not Found", obj: ["error": "الروم مش موجودة."]); return }
                guard let player = room.players.first(where: { $0.id == pid }) else {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "اللاعب غير موجود في الروم."]); return
                }
                cleanupVoicePeers(room)
                let prev = room.voicePeers[pid]
                room.voicePeers[pid] = VoicePeer(name: player.name, muted: muted, lastSeen: Date().timeIntervalSince1970)
                if prev == nil || prev?.muted != muted { room.version += 1 }
                let peersOut: [[String: Any]] = room.voicePeers.map { (k, v) in
                    ["id": k, "name": v.name, "muted": v.muted]
                }
                sendJson(fd, obj: ["ok": true, "voicePeers": peersOut, "room": serializeRoom(room)])
                return

            case "/api/voice/leave":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                guard let room = rooms[code] else { sendJson(fd, obj: ["ok": true]); return }
                if room.voicePeers.removeValue(forKey: pid) != nil {
                    room.version += 1
                }
                sendJson(fd, obj: ["ok": true, "room": serializeRoom(room)])
                return

            case "/api/voice/chunk":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                let pcm = (body["pcm"] as? String) ?? ""
                let sr = intFromAny(body["sr"]) ?? 8000
                guard let room = rooms[code] else { sendJson(fd, status: "404 Not Found", obj: ["error": "الروم مش موجودة."]); return }
                guard let sender = room.players.first(where: { $0.id == pid }) else {
                    sendJson(fd, status: "403 Forbidden", obj: ["error": "غير مصرح بإرسال الصوت خارج الروم."]); return
                }
                if pcm.isEmpty || pcm.count > 48000 {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "بيانات صوت غير صالحة."]); return
                }
                cleanupVoicePeers(room)
                let now = Date().timeIntervalSince1970
                if var peer = room.voicePeers[pid] {
                    peer.lastSeen = now
                    room.voicePeers[pid] = peer
                }
                room.nextVoiceChunkId += 1
                room.voiceChunks = room.voiceChunks.filter { now - $0.ts <= 6.0 }
                room.voiceChunks.append(VoiceChunk(id: room.nextVoiceChunkId, from: pid, name: sender.name, sr: max(6000, min(16000, sr)), pcm: pcm, ts: now))
                if room.voiceChunks.count > 80 { room.voiceChunks = Array(room.voiceChunks.suffix(80)) }
                sendJson(fd, obj: ["ok": true, "id": room.nextVoiceChunkId])
                return

            case "/api/start":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                guard let room = rooms[code], room.hostId == pid else {
                    sendJson(fd, status: "403 Forbidden", obj: ["error": "المضيف بس اللي يقدر يبدأ الجيم."]); return
                }
                if room.players.count < 2 {
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "لازم على الأقل لاعبين."]); return
                }
                room.deck = createOfficialDeck(); room.discard.removeAll()
                room.round = 1; room.dealerIndex = 0
                room.players.forEach { $0.totalScore = 0 }
                startRound(room)
                sendJson(fd, obj: ["room": serializeRoom(room)])
                return

            case "/api/action":
                let code = String(describing: body["roomCode"] ?? "").trimmingCharacters(in: .whitespaces).uppercased()
                let pid = (body["playerId"] as? String) ?? ""
                let act = (body["action"] as? String) ?? ""
                guard let room = rooms[code] else {
                    sendJson(fd, status: "404 Not Found", obj: ["error": "الروم مش موجودة."]); return
                }
                switch act {
                case "next_round":
                    guard room.hostId == pid, room.phase == "round_end" else {
                        sendJson(fd, status: "403 Forbidden", obj: ["error": "غير مسموح."]); return
                    }
                    room.round += 1; room.dealerIndex = (room.dealerIndex + 1) % room.players.count
                    startRound(room)
                    sendJson(fd, obj: ["room": serializeRoom(room)])
                    return
                case "rematch":
                    guard room.hostId == pid, room.phase == "game_over" else {
                        sendJson(fd, status: "403 Forbidden", obj: ["error": "غير مسموح."]); return
                    }
                    room.deck = createOfficialDeck(); room.discard.removeAll()
                    room.round = 1; room.dealerIndex = 0
                    room.players.forEach { $0.totalScore = 0 }
                    startRound(room)
                    sendJson(fd, obj: ["room": serializeRoom(room)])
                    return
                case "choose_target":
                    guard let pa = room.pendingAction, pa.actorId == pid else {
                        sendJson(fd, status: "403 Forbidden", obj: ["error": "مش دورك تختار."]); return
                    }
                    let tid = (body["targetId"] as? String) ?? ""
                    guard pa.eligibleIds.contains(tid),
                          let actor = room.players.first(where: { $0.id == pid }),
                          let target = room.players.first(where: { $0.id == tid }) else {
                        sendJson(fd, status: "400 Bad Request", obj: ["error": "لاعب غير متاح."]); return
                    }
                    room.pendingAction = nil
                    executeTargetedAction(room, actor: actor, card: pa.card, target: target)
                    if room.phase == "playing" && room.pendingAction == nil && room.queuedActions.isEmpty && !isRoundOver(room) {
                        room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex)
                    }
                    continueFlow(room)
                    sendJson(fd, obj: ["room": serializeRoom(room)])
                    return
                case "choose_thief":
                    guard let pa = room.pendingAction, pa.actorId == pid, pa.card.actionType == "thief" else {
                        sendJson(fd, status: "403 Forbidden", obj: ["error": "مش دورك تختار سرقة."]); return
                    }
                    let tid = (body["targetId"] as? String) ?? ""
                    let zone = (body["zone"] as? String) ?? ""
                    let cardId = intFromAny(body["cardId"])
                    guard pa.eligibleIds.contains(tid),
                          let actor = room.players.first(where: { $0.id == pid }),
                          let target = room.players.first(where: { $0.id == tid }) else {
                        sendJson(fd, status: "400 Bad Request", obj: ["error": "لاعب غير متاح."]); return
                    }
                    let (ok, err) = executeThiefAction(room, actor: actor, actionCard: pa.card, target: target, zone: zone, cardId: cardId)
                    if !ok {
                        sendJson(fd, status: "400 Bad Request", obj: ["error": err ?? "اختيار غير صالح."]); return
                    }
                    room.pendingAction = nil
                    if room.phase == "playing" && room.pendingAction == nil && room.queuedActions.isEmpty && !isRoundOver(room) {
                        room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex)
                    }
                    continueFlow(room)
                    sendJson(fd, obj: ["room": serializeRoom(room)])
                    return
                case "choose_swap":
                    guard let pa = room.pendingAction, pa.actorId == pid, pa.card.actionType == "swap" else {
                        sendJson(fd, status: "403 Forbidden", obj: ["error": "مش دورك تختار تبديل."]); return
                    }
                    let pAId = (body["playerAId"] as? String) ?? ""
                    let pBId = (body["playerBId"] as? String) ?? ""
                    let zoneA = (body["zoneA"] as? String) ?? ""
                    let zoneB = (body["zoneB"] as? String) ?? ""
                    let cardAId = intFromAny(body["cardAId"])
                    let cardBId = intFromAny(body["cardBId"])
                    guard pa.eligibleIds.contains(pAId), pa.eligibleIds.contains(pBId),
                          let actor = room.players.first(where: { $0.id == pid }),
                          let playerA = room.players.first(where: { $0.id == pAId }),
                          let playerB = room.players.first(where: { $0.id == pBId }) else {
                        sendJson(fd, status: "400 Bad Request", obj: ["error": "لاعب غير متاح للتبديل."]); return
                    }
                    let (ok, err) = executeSwapAction(room, actor: actor, actionCard: pa.card, playerA: playerA, zoneA: zoneA, cardAId: cardAId, playerB: playerB, zoneB: zoneB, cardBId: cardBId)
                    if !ok {
                        sendJson(fd, status: "400 Bad Request", obj: ["error": err ?? "تبديل غير صالح."]); return
                    }
                    room.pendingAction = nil
                    if room.phase == "playing" && room.pendingAction == nil && room.queuedActions.isEmpty && !isRoundOver(room) {
                        room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex)
                    }
                    continueFlow(room)
                    sendJson(fd, obj: ["room": serializeRoom(room)])
                    return
                case "hit", "stay":
                    if room.phase != "playing" || room.pendingAction != nil {
                        sendJson(fd, status: "400 Bad Request", obj: ["error": "استنى شوية."]); return
                    }
                    let curr = room.players[room.currentPlayerIndex]
                    if curr.id != pid {
                        sendJson(fd, status: "403 Forbidden", obj: ["error": "مش دورك دلوقتي!"]); return
                    }
                    if act == "hit" {
                        if let c = drawCard(room) {
                            let paused = applyDrawnCard(room, player: curr, card: c, silentDeal: false)
                            if !paused && !isRoundOver(room) {
                                room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex)
                            }
                            continueFlow(room)
                        } else {
                            finishRound(room)
                        }
                    } else {
                        let sc = (calcScore(curr)["total"] as? Int) ?? 0
                        curr.status = "stayed"
                        addLog(room, "\(curr.name) وقف وضمّن \(sc) نقطة.")
                        if isRoundOver(room) { finishRound(room) }
                        else { room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex); continueFlow(room) }
                    }
                    sendJson(fd, obj: ["room": serializeRoom(room)])
                    return
                default:
                    sendJson(fd, status: "400 Bad Request", obj: ["error": "أمر غير معروف."]); return
                }
            default:
                sendJson(fd, status: "404 Not Found", obj: ["error": "Not found"])
            }
        }
    }

    private func intFromAny(_ val: Any?) -> Int? {
        if let i = val as? Int { return i }
        if let n = val as? NSNumber { return n.intValue }
        if let s = val as? String { return Int(s) }
        return nil
    }

    private func sendAll(_ fd: Int32, _ data: Data) -> Bool {
        return data.withUnsafeBytes { raw in
            guard let ptr = raw.baseAddress else { return false }
            var sent = 0
            while sent < data.count {
                let n = send(fd, ptr.advanced(by: sent), data.count - sent, 0)
                if n <= 0 { return false }
                sent += n
            }
            return true
        }
    }

    private func sendJson(_ fd: Int32, status: String = "200 OK", obj: [String: Any]) {
        let data = (try? JSONSerialization.data(withJSONObject: obj)) ?? Data("{}".utf8)
        sendResponse(fd, status: status, contentType: "application/json; charset=utf-8", body: data)
    }

    private func sendResponse(_ fd: Int32, status: String, contentType: String, body: Data) {
        let header = "HTTP/1.1 \(status)\r\nContent-Type: \(contentType)\r\nContent-Length: \(body.count)\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n"
        var full = Data(header.utf8)
        full.append(body)
        _ = sendAll(fd, full)
    }

    private func sendVideoFile(_ fd: Int32, fileURL: URL, rangeHeader: String?) {
        guard let attrs = try? FileManager.default.attributesOfItem(atPath: fileURL.path),
              let fileSizeNum = attrs[.size] as? NSNumber,
              let handle = try? FileHandle(forReadingFrom: fileURL) else {
            sendJson(fd, status: "404 Not Found", obj: ["error": "Video not found"])
            return
        }
        defer { try? handle.close() }
        let fileSize = fileSizeNum.int64Value
        var start: Int64 = 0
        var end: Int64 = fileSize - 1
        var isPartial = false

        if let rh = rangeHeader, rh.lowercased().hasPrefix("bytes=") {
            let spec = String(rh.dropFirst(6)).components(separatedBy: ",").first ?? ""
            let bounds = spec.components(separatedBy: "-")
            if bounds.count == 2 {
                let sStr = bounds[0].trimmingCharacters(in: .whitespaces)
                let eStr = bounds[1].trimmingCharacters(in: .whitespaces)
                if !sStr.isEmpty, let s = Int64(sStr) {
                    start = s
                    if !eStr.isEmpty, let e = Int64(eStr) { end = min(e, fileSize - 1) }
                    isPartial = true
                } else if !eStr.isEmpty, let suffix = Int64(eStr) {
                    start = max(0, fileSize - suffix)
                    isPartial = true
                }
            }
        }

        if start < 0 || start >= fileSize || end < start {
            let hdr = "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */\(fileSize)\r\nConnection: close\r\n\r\n"
            _ = sendAll(fd, Data(hdr.utf8))
            return
        }

        let length = end - start + 1
        let statusLine = isPartial ? "HTTP/1.1 206 Partial Content" : "HTTP/1.1 200 OK"
        var hdr = "\(statusLine)\r\nContent-Type: video/mp4\r\nAccept-Ranges: bytes\r\nContent-Length: \(length)\r\nCache-Control: public, max-age=3600\r\n"
        if isPartial {
            hdr += "Content-Range: bytes \(start)-\(end)/\(fileSize)\r\n"
        }
        hdr += "Connection: close\r\n\r\n"
        guard sendAll(fd, Data(hdr.utf8)) else { return }

        do {
            try handle.seek(toOffset: UInt64(start))
            var remaining = length
            while remaining > 0 {
                let chunkSize = Int(min(65536, remaining))
                guard let chunk = try handle.read(upToCount: chunkSize), !chunk.isEmpty else { break }
                if !sendAll(fd, chunk) { break }
                remaining -= Int64(chunk.count)
            }
        } catch {
            return
        }
    }

    private func cleanupVoicePeers(_ room: Room) {
        let now = Date().timeIntervalSince1970
        let stale = room.voicePeers.filter { now - $0.value.lastSeen > 15.0 }.map { $0.key }
        for k in stale { room.voicePeers.removeValue(forKey: k) }
    }

    // MARK: - 7MOMEN V2 Official Game Engine (122 Cards)
    private func audioKeyForCard(_ card: Card) -> String {
        return card.key
            .replacingOccurrences(of: "+", with: "plus")
            .replacingOccurrences(of: "-", with: "minus")
            .replacingOccurrences(of: "%", with: "div")
    }

    private func createOfficialDeck() -> [Card] {
        var list: [Card] = []
        var uid = 1
        // Numbers 0..13 (0 x1, 1..13 x n -> 92 cards)
        list.append(Card(id: uid, type: "number", value: 0, modType: "", actionType: "", key: "num_0", label: "0")); uid += 1
        for n in 1...13 {
            for _ in 0..<n {
                list.append(Card(id: uid, type: "number", value: n, modType: "", actionType: "", key: "num_\(n)", label: "\(n)")); uid += 1
            }
        }
        // Positive Modifiers (6 cards)
        for v in [2, 4, 6, 8, 10] {
            list.append(Card(id: uid, type: "modifier", value: v, modType: "add", actionType: "", key: "mod_+\(v)", label: "+\(v)")); uid += 1
        }
        list.append(Card(id: uid, type: "modifier", value: 2, modType: "x2", actionType: "", key: "mod_x2", label: "x2")); uid += 1
        // Negative Modifiers (6 cards)
        for v in [2, 4, 6, 8, 10] {
            list.append(Card(id: uid, type: "modifier", value: -v, modType: "add", actionType: "", key: "mod_-\(v)", label: "-\(v)")); uid += 1
        }
        list.append(Card(id: uid, type: "modifier", value: 2, modType: "div2", actionType: "", key: "mod_%2", label: "%2")); uid += 1
        // 6 Action Cards x 3 copies each (18 cards) -> Total 122 cards
        for _ in 0..<3 {
            list.append(Card(id: uid, type: "action", value: 0, modType: "", actionType: "second_chance", key: "act_second_chance", label: "فرصة تانية")); uid += 1
            list.append(Card(id: uid, type: "action", value: 0, modType: "", actionType: "freeze", key: "act_freeze", label: "تجميد")); uid += 1
            list.append(Card(id: uid, type: "action", value: 0, modType: "", actionType: "flip_three", key: "act_flip_three", label: "اسحب 3 كروت")); uid += 1
            list.append(Card(id: uid, type: "action", value: 0, modType: "", actionType: "swap", key: "act_swap", label: "بدّل")); uid += 1
            list.append(Card(id: uid, type: "action", value: 0, modType: "", actionType: "thief", key: "act_thief", label: "الحرامي")); uid += 1
            list.append(Card(id: uid, type: "action", value: 0, modType: "", actionType: "reset", key: "act_reset", label: "صفّر العدّاد")); uid += 1
        }
        list.shuffle()
        return list
    }

    private func calcScore(_ p: Player) -> [String: Any] {
        if p.status == "busted" {
            return ["numSum": 0, "afterX2": 0, "addBonus": 0, "flip7Bonus": 0, "total": 0, "hasX2": false, "hasDiv2": false]
        }
        let numSum = p.numbers.reduce(0) { $0 + $1.value }
        let hasX2 = p.modifiers.contains { $0.modType == "x2" }
        let hasDiv2 = p.modifiers.contains { $0.modType == "div2" }
        let afterX2: Int
        if hasX2 && !hasDiv2 {
            afterX2 = numSum * 2
        } else if hasDiv2 && !hasX2 {
            afterX2 = Int((Double(numSum) / 2.0).rounded())
        } else {
            afterX2 = numSum
        }
        let addBonus = p.modifiers.filter { $0.modType == "add" }.reduce(0) { $0 + $1.value }
        let flip7Bonus = p.numbers.count >= 7 ? 15 : 0
        let total = max(0, afterX2 + addBonus + flip7Bonus)
        return ["numSum": numSum, "afterX2": afterX2, "addBonus": addBonus, "flip7Bonus": flip7Bonus, "total": total, "hasX2": hasX2, "hasDiv2": hasDiv2]
    }

    private func addLog(_ room: Room, _ text: String) {
        room.logs.insert(text, at: 0)
        if room.logs.count > 40 { room.logs.removeLast() }
        room.liveMessage = text
    }

    private func pushEvent(_ room: Room, _ kind: String, _ extra: [String: Any]) {
        room.nextEventId += 1
        var ev: [String: Any] = ["id": room.nextEventId, "kind": kind]
        for (k, v) in extra { ev[k] = v }
        room.events.append(ev)
        if room.events.count > 30 { room.events.removeFirst() }
    }

    private func drawCard(_ room: Room) -> Card? {
        if room.deck.isEmpty {
            if room.discard.isEmpty { return nil }
            room.deck = room.discard.shuffled()
            room.discard.removeAll()
            addLog(room, "تم إعادة تفنيط الكروت المستعملة.")
        }
        return room.deck.removeLast()
    }

    private func activePlayers(_ room: Room) -> [Player] { room.players.filter { $0.status == "active" } }
    private func isRoundOver(_ room: Room) -> Bool { room.players.contains { $0.status == "flip7" } || activePlayers(room).isEmpty }

    private func findNextActive(_ room: Room, _ fromIdx: Int) -> Int {
        let n = room.players.count
        guard n > 0 else { return -1 }
        for step in 1...n {
            let idx = (fromIdx + step + n) % n
            if room.players[idx].status == "active" { return idx }
        }
        return -1
    }

    private func finishRound(_ room: Room) {
        room.pendingAction = nil; room.dealQueue.removeAll(); room.queuedActions.removeAll()
        room.phase = "round_end"
        var rows: [[String: Any]] = []
        for p in room.players {
            let sc = calcScore(p)
            p.totalScore += (sc["total"] as? Int) ?? 0
            rows.append(["playerId": p.id, "name": p.name, "status": p.status, "score": sc, "totalScore": p.totalScore])
        }
        room.lastRoundSummary = rows
        if room.players.contains(where: { $0.totalScore >= room.targetScore }),
           let champ = room.players.max(by: { $0.totalScore < $1.totalScore }) {
            room.phase = "game_over"; room.championName = champ.name
            addLog(room, "🏆 مبروك \(champ.name) كسب الجيم بـ \(champ.totalScore) نقطة!")
            pushEvent(room, "win", ["cardKey": "num_7", "audioKey": "ev_win", "callName": champ.name, "title": "مبروك يا \(champ.name)!", "subtitle": "كسب الجيم بـ \(champ.totalScore) نقطة"])
        } else {
            room.championName = nil
            addLog(room, "انتهت الجولة \(room.round) — جاهزين للجولة الجاية.")
        }
        room.version += 1
    }

    private func startRound(_ room: Room) {
        for p in room.players {
            room.discard.append(contentsOf: p.numbers)
            room.discard.append(contentsOf: p.modifiers)
            if let sc = p.secondChanceCard { room.discard.append(sc) }
            p.numbers.removeAll(); p.modifiers.removeAll()
            p.hasSecondChance = false; p.secondChanceCard = nil
            p.status = "active"; p.lastCardId = nil
        }
        room.phase = "dealing"; room.pendingAction = nil; room.queuedActions.removeAll(); room.lastRoundSummary = nil
        let n = room.players.count
        room.dealQueue = (0..<n).map { (room.dealerIndex + $0) % n }
        addLog(room, "--- بداية الجولة \(room.round) (الموزع: \(room.players[room.dealerIndex].name)) ---")
        continueFlow(room)
    }

    private func applyDrawnCard(_ room: Room, player: Player, card: Card, silentDeal: Bool) -> Bool {
        player.lastCardId = card.id
        if card.type == "number" {
            if player.numbers.contains(where: { $0.value == card.value }) {
                if player.hasSecondChance {
                    room.discard.append(card)
                    if let sc = player.secondChanceCard { room.discard.append(sc) }
                    player.hasSecondChance = false; player.secondChanceCard = nil
                    addLog(room, "❤️ \(player.name) سحب \(card.value) متكرر لكن الفرصة التانية أنقذته!")
                    pushEvent(room, "rescue", ["cardKey": "act_second_chance", "audioKey": "ev_rescue", "callName": player.name, "title": "فرصة تانية أنقذت \(player.name)!", "subtitle": "اترمى كارت \(card.value) المتكرر وكمل الجولة"])
                } else {
                    room.discard.append(card); player.status = "busted"
                    addLog(room, "💥 \(player.name) سحب \(card.value) متكرر واتحرق! (0 نقطة)")
                    pushEvent(room, "bust", ["cardKey": card.key, "audioKey": "ev_bust", "callName": player.name, "title": "\(player.name) اتحرق!", "subtitle": "سحب رقم \(card.value) متكرر وخرج بصفر نقطة"])
                }
            } else {
                player.numbers.append(card); player.numbers.sort { $0.value < $1.value }
                addLog(room, "\(player.name) سحب رقم \(card.value).")
                if player.numbers.count >= 7 {
                    player.status = "flip7"
                    addLog(room, "🔥 \(player.name) عمل 7MOMEN! (+15 بونص ونهاية الجولة فوراً)")
                    pushEvent(room, "flip7", ["cardKey": card.key, "audioKey": "ev_flip7", "callName": player.name, "title": "7MOMEN! \(player.name) قفّل الجولة!", "subtitle": "جمع 7 أرقام مختلفة وكسب +15 نقطة بونص"])
                } else if !silentDeal {
                    pushEvent(room, "number", ["cardKey": card.key, "audioKey": card.key, "cardValue": card.value, "title": "رقم \(card.value)", "subtitle": "\(player.name) سحب كارت \(card.value)"])
                }
            }
            return false
        }
        if card.type == "modifier" {
            player.modifiers.append(card)
            let isNeg = (card.modType == "div2" || card.value < 0)
            let icon = isNeg ? "💀" : "✨"
            let title: String
            if card.modType == "x2" { title = "دابل ×2!" }
            else if card.modType == "div2" { title = "قسمة على 2!" }
            else if card.value < 0 { title = "خصم \(card.label)!" }
            else { title = "بونص \(card.label)!" }
            addLog(room, "\(icon) \(player.name) سحب كارت تعديل \(card.label)!")
            if !silentDeal {
                pushEvent(room, "modifier", ["cardKey": card.key, "audioKey": audioKeyForCard(card), "modType": card.modType, "title": title, "subtitle": "\(player.name) سحب \(card.label)"])
            }
            return false
        }
        if card.type == "action" {
            if card.actionType == "second_chance" {
                if !player.hasSecondChance {
                    player.hasSecondChance = true; player.secondChanceCard = card
                    addLog(room, "❤️ \(player.name) حصل على كارت فرصة تانية.")
                    pushEvent(room, "second_chance", ["cardKey": "act_second_chance", "audioKey": "act_second_chance", "title": "فرصة تانية!", "subtitle": "\(player.name) معاه قلب الحماية"])
                    return false
                }
                let eligible = activePlayers(room).filter { $0.id != player.id && !$0.hasSecondChance }
                if eligible.isEmpty { room.discard.append(card); return false }
                if eligible.count == 1 {
                    let t = eligible[0]; t.hasSecondChance = true; t.secondChanceCard = card
                    addLog(room, "❤️ \(player.name) ادّى فرصة تانية لـ \(t.name).")
                    pushEvent(room, "second_chance", ["cardKey": "act_second_chance", "audioKey": "act_second_chance", "callName": t.name, "title": "فرصة تانية لـ \(t.name)!", "subtitle": "\(player.name) ادّاله كارت القلب"])
                    return false
                }
                room.pendingAction = PendingAction(actorId: player.id, card: card, actionMode: "target", eligibleIds: eligible.map { $0.id }, desc: "\(player.name) معاه فرصة تانية بالفعل — اختار لاعب تديله الكارت:")
                return true
            }
            if card.actionType == "freeze" || card.actionType == "flip_three" {
                let eligible = activePlayers(room)
                if eligible.isEmpty { room.discard.append(card); return false }
                if eligible.count == 1 { executeTargetedAction(room, actor: player, card: card, target: eligible[0]); return false }
                let isFreeze = card.actionType == "freeze"
                pushEvent(room, "power_drawn", ["cardKey": card.key, "audioKey": card.key, "actionType": card.actionType, "title": isFreeze ? "كارت تجميد!" : "تلات سيوف!", "subtitle": "\(player.name) بيختار الضحية..."])
                room.pendingAction = PendingAction(actorId: player.id, card: card, actionMode: "target", eligibleIds: eligible.map { $0.id }, desc: isFreeze ? "\(player.name) سحب كارت تجميد! اختار لاعب يتجمّد ويحتفظ بنقطه:" : "\(player.name) سحب كارت 3 سيوف! اختار لاعب يسحب 3 كروت ورا بعض:")
                return true
            }
            if card.actionType == "reset" {
                room.discard.append(card)
                room.discard.append(contentsOf: player.numbers)
                room.discard.append(contentsOf: player.modifiers)
                if let sc = player.secondChanceCard { room.discard.append(sc) }
                player.numbers.removeAll(); player.modifiers.removeAll()
                player.hasSecondChance = false; player.secondChanceCard = nil
                player.status = "active"
                addLog(room, "🔥 \(player.name) سحب صفّر العدّاد! رمى كل ورقه وهيبدا من الأول.")
                pushEvent(room, "reset", [
                    "cardKey": "act_reset", "audioKey": "act_reset",
                    "audioChain": ["ev_reset_prefix", "@name:\(player.name)", "ev_reset_suffix"],
                    "callName": player.name,
                    "title": "صفّر العدّاد! \(player.name)",
                    "subtitle": "رمى كل ورقه وهيبدا من الأول من غير ما يتحرق!"
                ])
                return false
            }
            if card.actionType == "thief" {
                let eligible = room.players.filter {
                    $0.id != player.id && $0.status != "busted" && (!$0.numbers.isEmpty || !$0.modifiers.isEmpty || $0.hasSecondChance)
                }
                if eligible.isEmpty {
                    room.discard.append(card)
                    addLog(room, "🥷 \(player.name) سحب الحرامي لكن مفيش ورق متاح للسرقة — الكارت اترمى.")
                    return false
                }
                pushEvent(room, "power_drawn", ["cardKey": "act_thief", "audioKey": "act_thief", "actionType": "thief", "title": "الحرامي نزل!", "subtitle": "\(player.name) بيختار ورقة يسرقها..."])
                room.pendingAction = PendingAction(actorId: player.id, card: card, actionMode: "thief", eligibleIds: eligible.map { $0.id }, desc: "\(player.name) سحب الحرامي! اختار أي كارت تسرقه من صحابك (أرقام أو بونص أو حتى القلب):")
                return true
            }
            if card.actionType == "swap" {
                let eligible = room.players.filter {
                    $0.status != "busted" && (!$0.numbers.isEmpty || !$0.modifiers.isEmpty || $0.hasSecondChance)
                }
                if eligible.count < 2 {
                    room.discard.append(card)
                    addLog(room, "🔁 \(player.name) سحب بدّل لكن مفيش لاعبين كفاية معاهم ورق للتبديل — الكارت اترمى.")
                    return false
                }
                pushEvent(room, "power_drawn", ["cardKey": "act_swap", "audioKey": "act_swap", "actionType": "swap", "title": "كارت بدّل!", "subtitle": "\(player.name) بيختار ورقتين يبدّلهم..."])
                room.pendingAction = PendingAction(actorId: player.id, card: card, actionMode: "swap", eligibleIds: eligible.map { $0.id }, desc: "\(player.name) سحب بدّل! اختار أي ورقتين بين لاعبين مختلفين (أرقام أو بونص أو قلب):")
                return true
            }
        }
        return false
    }

    private func extractCardFromPlayer(_ player: Player, zone: String, cardId: Int?) -> Card? {
        if zone == "number" {
            if let cid = cardId, let idx = player.numbers.firstIndex(where: { $0.id == cid }) {
                return player.numbers.remove(at: idx)
            }
        } else if zone == "modifier" {
            if let cid = cardId, let idx = player.modifiers.firstIndex(where: { $0.id == cid }) {
                return player.modifiers.remove(at: idx)
            }
        } else if zone == "second_chance" {
            if player.hasSecondChance, let sc = player.secondChanceCard {
                if cardId == nil || sc.id == cardId {
                    player.hasSecondChance = false
                    player.secondChanceCard = nil
                    return sc
                }
            }
        }
        return nil
    }

    private func giveCardToPlayer(_ room: Room, player: Player, card: Card) {
        if card.type == "number" {
            player.numbers.append(card)
        } else if card.type == "modifier" {
            player.modifiers.append(card)
        } else if card.type == "action" && card.actionType == "second_chance" {
            if !player.hasSecondChance {
                player.hasSecondChance = true
                player.secondChanceCard = card
            } else {
                room.discard.append(card)
            }
        }
    }

    private func resolvePlayerPostTransfer(_ room: Room, player: Player, incomingCard: Card?) {
        if player.status == "busted" { return }
        var seen: [Int: Card] = [:]
        var dupCard: Card? = nil
        for c in player.numbers {
            if seen[c.value] != nil {
                if let inc = incomingCard, inc.type == "number", inc.value == c.value {
                    dupCard = inc
                } else {
                    dupCard = c
                }
                break
            }
            seen[c.value] = c
        }
        if let dup = dupCard {
            if let idx = player.numbers.firstIndex(where: { $0.id == dup.id }) {
                player.numbers.remove(at: idx)
            }
            room.discard.append(dup)
            if player.hasSecondChance {
                if let sc = player.secondChanceCard { room.discard.append(sc) }
                player.hasSecondChance = false; player.secondChanceCard = nil
                addLog(room, "❤️ \(player.name) جاله رقم \(dup.value) متكرر بعد الحركة لكن الفرصة التانية أنقذته!")
                pushEvent(room, "rescue", ["cardKey": "act_second_chance", "audioKey": "ev_rescue", "callName": player.name, "dupKey": dup.key, "title": "فرصة تانية أنقذت \(player.name)!", "subtitle": "اترمى كارت \(dup.value) المتكرر وكمل الجولة"])
            } else {
                player.status = "busted"
                addLog(room, "💥 \(player.name) بقى معاه رقم \(dup.value) متكرر واتحرق! (0 نقطة)")
                pushEvent(room, "bust", ["cardKey": dup.key, "audioKey": "ev_bust", "callName": player.name, "title": "\(player.name) اتحرق!", "subtitle": "جاله رقم \(dup.value) متكرر وخرج بصفر نقطة"])
            }
        } else {
            player.numbers.sort { $0.value < $1.value }
            if player.numbers.count >= 7 && player.status == "active" {
                player.status = "flip7"
                let topKey = incomingCard?.key ?? player.numbers.last?.key ?? "num_7"
                addLog(room, "🔥 \(player.name) عمل 7MOMEN! (+15 بونص ونهاية الجولة فوراً)")
                pushEvent(room, "flip7", ["cardKey": topKey, "audioKey": "ev_flip7", "callName": player.name, "title": "7MOMEN! \(player.name) قفّل الجولة!", "subtitle": "جمع 7 أرقام مختلفة وكسب +15 نقطة بونص"])
            }
        }
    }

    private func executeThiefAction(_ room: Room, actor: Player, actionCard: Card, target: Player, zone: String, cardId: Int?) -> (Bool, String?) {
        guard zone == "number" || zone == "modifier" || zone == "second_chance" else {
            return (false, "اختيار كارت غير صالح للسرقة.")
        }
        guard let stolen = extractCardFromPlayer(target, zone: zone, cardId: cardId) else {
            return (false, "الكارت ده مش موجود عند اللاعب.")
        }
        room.discard.append(actionCard)
        giveCardToPlayer(room, player: actor, card: stolen)
        actor.lastCardId = stolen.id
        let aKey = audioKeyForCard(stolen)
        addLog(room, "🥷 \(actor.name) سرق (\(stolen.label)) من \(target.name)!")
        pushEvent(room, "thief", [
            "cardKey": stolen.key, "audioKey": aKey,
            "audioChain": ["@name:\(actor.name)", "ev_stole", aKey, "ev_from", "@name:\(target.name)"],
            "title": "\(actor.name) سرق \(stolen.label)!",
            "subtitle": "من \(target.name)"
        ])
        if stolen.type == "number" {
            resolvePlayerPostTransfer(room, player: actor, incomingCard: stolen)
        }
        return (true, nil)
    }

    private func executeSwapAction(_ room: Room, actor: Player, actionCard: Card, playerA: Player, zoneA: String, cardAId: Int?, playerB: Player, zoneB: String, cardBId: Int?) -> (Bool, String?) {
        if playerA.id == playerB.id {
            return (false, "لازم تختار ورقتين من لاعبين مختلفين!")
        }
        guard let cardA = extractCardFromPlayer(playerA, zone: zoneA, cardId: cardAId) else {
            return (false, "الورقة الأولى مش موجودة.")
        }
        guard let cardB = extractCardFromPlayer(playerB, zone: zoneB, cardId: cardBId) else {
            giveCardToPlayer(room, player: playerA, card: cardA)
            return (false, "الورقة التانية مش موجودة.")
        }
        room.discard.append(actionCard)
        giveCardToPlayer(room, player: playerA, card: cardB)
        giveCardToPlayer(room, player: playerB, card: cardA)
        playerA.lastCardId = cardB.id
        playerB.lastCardId = cardA.id
        addLog(room, "🔁 \(playerA.name) بدّل (\(cardA.label)) مع \(playerB.name) (\(cardB.label))!")
        pushEvent(room, "swap", [
            "cardKey": "act_swap", "audioKey": "act_swap",
            "audioChain": ["@name:\(playerA.name)", "ev_swapped_with", "@name:\(playerB.name)"],
            "title": "\(playerA.name) بدّل مع \(playerB.name)!",
            "subtitle": "(\(cardA.label)) مكان (\(cardB.label))"
        ])
        resolvePlayerPostTransfer(room, player: playerA, incomingCard: cardB)
        resolvePlayerPostTransfer(room, player: playerB, incomingCard: cardA)
        return (true, nil)
    }

    private func executeTargetedAction(_ room: Room, actor: Player, card: Card, target: Player) {
        if card.actionType == "second_chance" {
            target.hasSecondChance = true; target.secondChanceCard = card
            addLog(room, "❤️ \(actor.name) ادّى فرصة تانية لـ \(target.name).")
            pushEvent(room, "second_chance", ["cardKey": "act_second_chance", "audioKey": "act_second_chance", "callName": target.name, "title": "فرصة تانية لـ \(target.name)!", "subtitle": "\(actor.name) ادّاله كارت القلب"])
        } else if card.actionType == "freeze" {
            room.discard.append(card); target.status = "frozen"
            let pts = (calcScore(target)["total"] as? Int) ?? 0
            addLog(room, "❄️ \(actor.name) جمّد \(target.name) (خرج بـ \(pts) نقطة).")
            pushEvent(room, "freeze", ["cardKey": "act_freeze", "audioKey": "ev_freeze", "callName": target.name, "title": "\(target.name) اتجمّد!", "subtitle": "خرج من الجولة بـ \(pts) نقطة"])
        } else if card.actionType == "flip_three" {
            room.discard.append(card)
            addLog(room, "⚔️ \(actor.name) لعب Flip Three على \(target.name)!")
            pushEvent(room, "flip_three", ["cardKey": "act_flip_three", "audioKey": "act_flip_three", "callName": target.name, "title": "تلات سيوف على \(target.name)!", "subtitle": "مجبر يسحب 3 كروت ورا بعض!"])
            var queued: [(String, Card)] = []
            for _ in 0..<3 {
                if target.status != "active" { break }
                guard let c = drawCard(room) else { break }
                if c.type == "action" && (c.actionType == "freeze" || c.actionType == "flip_three" || c.actionType == "swap" || c.actionType == "thief") {
                    queued.append((target.id, c)); continue
                }
                if applyDrawnCard(room, player: target, card: c, silentDeal: false) {
                    room.queuedActions.append(contentsOf: queued); return
                }
                if target.status == "flip7" { return }
            }
            room.queuedActions.append(contentsOf: queued)
        }
    }

    private func continueFlow(_ room: Room) {
        while true {
            if room.pendingAction != nil { room.version += 1; scheduleBotIfNeeded(room); return }
            if isRoundOver(room) { finishRound(room); return }
            if !room.queuedActions.isEmpty {
                let (aid, ac) = room.queuedActions.removeFirst()
                let actor = room.players.first { $0.id == aid } ?? room.players[0]
                if applyDrawnCard(room, player: actor, card: ac, silentDeal: false) {
                    room.version += 1; scheduleBotIfNeeded(room); return
                }
                continue
            }
            if room.phase == "dealing" {
                if !room.dealQueue.isEmpty {
                    let idx = room.dealQueue.removeFirst()
                    let p = room.players[idx]
                    if p.status != "active" { continue }
                    room.currentPlayerIndex = idx
                    guard let c = drawCard(room) else { finishRound(room); return }
                    if applyDrawnCard(room, player: p, card: c, silentDeal: true) {
                        room.version += 1; scheduleBotIfNeeded(room); return
                    }
                    continue
                } else {
                    room.phase = "playing"
                    room.currentPlayerIndex = findNextActive(room, room.dealerIndex - 1)
                    if room.currentPlayerIndex == -1 { finishRound(room); return }
                    room.liveMessage = "دور \(room.players[room.currentPlayerIndex].name): اسحب كارت (Hit) أو اقف (Stay)."
                    room.version += 1; scheduleBotIfNeeded(room); return
                }
            }
            if room.phase == "playing" {
                var curr = room.players[room.currentPlayerIndex]
                if curr.status != "active" {
                    let nxt = findNextActive(room, room.currentPlayerIndex)
                    if nxt == -1 { finishRound(room); return }
                    room.currentPlayerIndex = nxt; curr = room.players[nxt]
                }
                room.liveMessage = "دور \(curr.name): اسحب كارت (Hit) أو اقف (Stay)."
                room.version += 1; scheduleBotIfNeeded(room); return
            }
            return
        }
    }

    private func scheduleBotIfNeeded(_ room: Room) {
        let code = room.code
        if let pa = room.pendingAction, let actor = room.players.first(where: { $0.id == pa.actorId }), actor.isBot {
            DispatchQueue.global().asyncAfter(deadline: .now() + 1.2) { [weak self] in self?.runBotStep(code) }
        } else if room.phase == "playing" {
            let curr = room.players[room.currentPlayerIndex]
            if curr.isBot && curr.status == "active" {
                DispatchQueue.global().asyncAfter(deadline: .now() + 1.4) { [weak self] in self?.runBotStep(code) }
            }
        }
    }

    private func botBestThiefPick(actor: Player, eligible: [Player]) -> (Player, String, Int?)? {
        let owned = Set(actor.numbers.map { $0.value })
        var best: (Int, Player, String, Int?)? = nil
        for t in eligible {
            if t.hasSecondChance, let sc = t.secondChanceCard, !actor.hasSecondChance {
                let score = 25
                if best == nil || score > best!.0 { best = (score, t, "second_chance", sc.id) }
            }
            for m in t.modifiers {
                let score: Int
                if m.modType == "x2" { score = 20 }
                else if m.modType == "div2" { score = -15 }
                else { score = m.value }
                if best == nil || score > best!.0 { best = (score, t, "modifier", m.id) }
            }
            for n in t.numbers {
                let score = owned.contains(n.value) ? -50 : n.value
                if best == nil || score > best!.0 { best = (score, t, "number", n.id) }
            }
        }
        if let b = best { return (b.1, b.2, b.3) }
        return nil
    }

    private func botBestSwapPick(actor: Player, eligible: [Player]) -> (Player, String, Int?, Player, String, Int?)? {
        guard eligible.count >= 2 else { return nil }
        if eligible.contains(where: { $0.id == actor.id }) {
            let others = eligible.filter { $0.id != actor.id }
            // Find actor's worst card to give away
            var giveCard: (Int, String, Int?)? = nil
            for m in actor.modifiers {
                let val = (m.modType == "div2") ? -20 : ((m.modType == "x2") ? 20 : m.value)
                if giveCard == nil || val < giveCard!.0 { giveCard = (val, "modifier", m.id) }
            }
            for n in actor.numbers {
                if giveCard == nil || n.value < giveCard!.0 { giveCard = (n.value, "number", n.id) }
            }
            if giveCard == nil, actor.hasSecondChance, let sc = actor.secondChanceCard {
                giveCard = (25, "second_chance", sc.id)
            }
            if let g = giveCard, let take = botBestThiefPick(actor: actor, eligible: others) {
                return (actor, g.1, g.2, take.0, take.1, take.2)
            }
        }
        // Fallback: swap first card of first two eligible players
        let pA = eligible[0]; let pB = eligible[1]
        func firstCard(_ p: Player) -> (String, Int?)? {
            if let c = p.numbers.first { return ("number", c.id) }
            if let c = p.modifiers.first { return ("modifier", c.id) }
            if p.hasSecondChance, let c = p.secondChanceCard { return ("second_chance", c.id) }
            return nil
        }
        if let a = firstCard(pA), let b = firstCard(pB) {
            return (pA, a.0, a.1, pB, b.0, b.1)
        }
        return nil
    }

    private func runBotStep(_ code: String) {
        lock.lock()
        defer { lock.unlock() }
        guard let room = rooms[code] else { return }
        if let pa = room.pendingAction, let actor = room.players.first(where: { $0.id == pa.actorId }), actor.isBot {
            let eligible = room.players.filter { pa.eligibleIds.contains($0.id) }
            room.pendingAction = nil
            if pa.card.actionType == "thief" {
                if let pick = botBestThiefPick(actor: actor, eligible: eligible) {
                    _ = executeThiefAction(room, actor: actor, actionCard: pa.card, target: pick.0, zone: pick.1, cardId: pick.2)
                } else {
                    room.discard.append(pa.card)
                }
            } else if pa.card.actionType == "swap" {
                if let pick = botBestSwapPick(actor: actor, eligible: eligible) {
                    _ = executeSwapAction(room, actor: actor, actionCard: pa.card, playerA: pick.0, zoneA: pick.1, cardAId: pick.2, playerB: pick.3, zoneB: pick.4, cardBId: pick.5)
                } else {
                    room.discard.append(pa.card)
                }
            } else {
                let others = eligible.filter { $0.id != actor.id }
                let pool = others.isEmpty ? eligible : others
                if !pool.isEmpty {
                    let target: Player
                    if pa.card.actionType == "second_chance" { target = pool.min { $0.totalScore < $1.totalScore }! }
                    else if pa.card.actionType == "freeze" { target = pool.max { ($0.totalScore + ((calcScore($0)["total"] as? Int) ?? 0)) < ($1.totalScore + ((calcScore($1)["total"] as? Int) ?? 0)) }! }
                    else { target = pool.max { $0.numbers.count < $1.numbers.count }! }
                    executeTargetedAction(room, actor: actor, card: pa.card, target: target)
                } else {
                    room.discard.append(pa.card)
                }
            }
            if room.phase == "playing" && room.pendingAction == nil && room.queuedActions.isEmpty && !isRoundOver(room) {
                room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex)
            }
            continueFlow(room)
            return
        }
        if room.phase == "playing" {
            let bot = room.players[room.currentPlayerIndex]
            guard bot.isBot && bot.status == "active" else { return }
            let sc = (calcScore(bot)["total"] as? Int) ?? 0
            let owned = Set(bot.numbers.map { $0.value })
            let pool = room.deck.isEmpty ? room.discard : room.deck
            let risk = (bot.hasSecondChance || pool.isEmpty || owned.isEmpty) ? 0 : (100 * pool.filter { $0.type == "number" && owned.contains($0.value) }.count) / pool.count
            let shouldHit = bot.hasSecondChance || !((sc >= 28 && risk >= 24) || (sc >= 20 && risk >= 32) || (bot.totalScore + sc >= room.targetScore && sc >= 15))
            if shouldHit {
                guard let c = drawCard(room) else { finishRound(room); return }
                let paused = applyDrawnCard(room, player: bot, card: c, silentDeal: false)
                if !paused && !isRoundOver(room) { room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex) }
                continueFlow(room)
            } else {
                bot.status = "stayed"
                addLog(room, "\(bot.name) وقف وضمّن \(sc) نقطة.")
                if isRoundOver(room) { finishRound(room) }
                else { room.currentPlayerIndex = findNextActive(room, room.currentPlayerIndex); continueFlow(room) }
            }
        }
    }

    private func serializeRoom(_ room: Room) -> [String: Any] {
        cleanupVoicePeers(room)
        let pool = room.deck.isEmpty ? room.discard : room.deck
        let playersArr: [[String: Any]] = room.players.map { p in
            let sc = calcScore(p)
            let owned = Set(p.numbers.map { $0.value })
            let risk = (p.hasSecondChance || pool.isEmpty || owned.isEmpty) ? 0 : (100 * pool.filter { $0.type == "number" && owned.contains($0.value) }.count) / pool.count
            return [
                "id": p.id, "name": p.name, "isBot": p.isBot, "isHost": p.id == room.hostId,
                "totalScore": p.totalScore, "numbers": p.numbers.map { $0.toDict() },
                "modifiers": p.modifiers.map { $0.toDict() }, "hasSecondChance": p.hasSecondChance,
                "secondChanceCard": p.secondChanceCard?.toDict() ?? NSNull(),
                "status": p.status, "lastCardId": p.lastCardId ?? NSNull(),
                "roundScore": sc, "bustRisk": risk
            ]
        }
        let paObj: Any = room.pendingAction.map {
            ["actorId": $0.actorId, "card": $0.card.toDict(), "actionMode": $0.actionMode, "eligibleIds": $0.eligibleIds, "desc": $0.desc]
        } ?? NSNull()
        let voicePeersArr: [[String: Any]] = room.voicePeers.map { (k, v) in
            ["id": k, "name": v.name, "muted": v.muted]
        }

        return [
            "code": room.code, "roomName": room.roomName, "hostId": room.hostId,
            "targetScore": room.targetScore, "maxPlayers": room.maxPlayers,
            "phase": room.phase, "round": room.round, "dealerIndex": room.dealerIndex,
            "currentPlayerIndex": room.currentPlayerIndex, "deckCount": room.deck.count,
            "discardCount": room.discard.count, "players": playersArr,
            "pendingAction": paObj, "logs": room.logs, "events": room.events, "chat": room.chat,
            "voicePeers": voicePeersArr,
            "liveMessage": room.liveMessage, "lastRoundSummary": room.lastRoundSummary ?? NSNull(),
            "championName": room.championName ?? NSNull(), "version": room.version,
            "lanUrl": "http://\(getLanIp()):\(port)"
        ]
    }
}
