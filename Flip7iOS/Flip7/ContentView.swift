import SwiftUI
import WebKit

struct GameWebView: UIViewRepresentable {
    let url: URL

    func makeCoordinator() -> Coordinator { Coordinator() }

    final class Coordinator {
        var lastLoaded: URL?
    }

    func makeUIView(context: Context) -> WKWebView {
        let config = WKWebViewConfiguration()
        config.allowsInlineMediaPlayback = true
        config.mediaTypesRequiringUserActionForPlayback = []
        let webView = WKWebView(frame: .zero, configuration: config)
        webView.isOpaque = false
        webView.backgroundColor = UIColor(red: 7/255, green: 25/255, blue: 27/255, alpha: 1)
        webView.scrollView.bounces = false
        webView.scrollView.contentInsetAdjustmentBehavior = .never
        context.coordinator.lastLoaded = url
        webView.load(URLRequest(url: url, cachePolicy: .reloadIgnoringLocalAndRemoteCacheData))
        return webView
    }

    func updateUIView(_ uiView: WKWebView, context: Context) {
        if context.coordinator.lastLoaded != url {
            context.coordinator.lastLoaded = url
            uiView.load(URLRequest(url: url, cachePolicy: .reloadIgnoringLocalAndRemoteCacheData))
        }
    }
}

struct ContentView: View {
    @ObservedObject var router: AppRouter

    var body: some View {
        GameWebView(url: router.currentURL)
            .ignoresSafeArea()
            .statusBarHidden(true)
            .preferredColorScheme(.dark)
    }
}
