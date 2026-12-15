import SwiftUI

final class AppRouter: ObservableObject {
    @Published var currentURL: URL = URL(string: "http://127.0.0.1:8000")!

    func handleDeepLink(_ url: URL) {
        guard url.scheme == "flip7", url.host == "join",
              let comps = URLComponents(url: url, resolvingAgainstBaseURL: false) else { return }
        let target = comps.queryItems?.first(where: { $0.name == "url" })?.value?.trimmingCharacters(in: .whitespacesAndNewlines)
        let room = comps.queryItems?.first(where: { $0.name == "room" })?.value?.trimmingCharacters(in: .whitespacesAndNewlines)
        if let base = target, !base.isEmpty {
            let clean = base.hasSuffix("/") ? String(base.dropLast()) : base
            let full = (room != nil && !room!.isEmpty) ? "\(clean)/?room=\(room!)" : clean
            if let dest = URL(string: full) {
                DispatchQueue.main.async {
                    self.currentURL = dest
                }
            }
        }
    }
}

@main
struct Flip7App: App {
    @StateObject private var router = AppRouter()

    init() {
        Flip7Server.shared.start()
    }

    var body: some Scene {
        WindowGroup {
            ContentView(router: router)
                .onAppear {
                    UIApplication.shared.isIdleTimerDisabled = true
                }
                .onOpenURL { url in
                    router.handleDeepLink(url)
                }
        }
    }
}
