// UIApplication entry linked into json-rpc-cli.
// A plain TCP trigger asks iOS to show Local Network. It does not speak MQTT or AMQP.
#import <Network/Network.h>
#import <UIKit/UIKit.h>

#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern int json_rpc_cli_main(void);

static int g_argc = 0;
static char **g_argv = NULL;
static dispatch_once_t g_once;
static nw_connection_t g_trigger = nil;

static void note(NSString *line) {
    fprintf(stdout, "%s\n", line.UTF8String);
    fflush(stdout);
    NSString *doc = NSSearchPathForDirectoriesInDomains(NSDocumentDirectory,
                                                         NSUserDomainMask, YES)
                        .firstObject;
    if (doc == nil) {
        return;
    }
    NSString *path = [doc stringByAppendingPathComponent:@"json-rpc-out.txt"];
    NSString *prior = [NSString stringWithContentsOfFile:path
                                                 encoding:NSUTF8StringEncoding
                                                    error:nil];
    NSString *body = prior == nil ? line : [prior stringByAppendingFormat:@"\n%@", line];
    [body writeToFile:path atomically:YES encoding:NSUTF8StringEncoding error:nil];
}

static void write_args(void) {
    const char *tmp = getenv("TMPDIR");
    if (tmp == NULL || tmp[0] == '\0') {
        tmp = "/tmp";
    }
    size_t length = strlen(tmp);
    int slash = tmp[length - 1] == '/';
    char path[1024];
    int written = snprintf(path, sizeof(path), "%s%sjson-rpc-args", tmp, slash ? "" : "/");
    if (written < 0 || (size_t)written >= sizeof(path)) {
        note(@"argument path is too long");
        return;
    }
    FILE *file = fopen(path, "wb");
    if (file == NULL) {
        note(@"argument file was not written");
        return;
    }
    uint32_t count = (uint32_t)g_argc;
    fwrite(&count, sizeof(count), 1, file);
    for (int index = 0; index < g_argc; index++) {
        const char *arg = g_argv[index] == NULL ? "" : g_argv[index];
        uint32_t len = (uint32_t)strlen(arg);
        fwrite(&len, sizeof(len), 1, file);
        if (len > 0) {
            fwrite(arg, 1, len, file);
        }
    }
    fclose(file);
}

static void trigger_local_network(void) {
    const char *address = g_argc >= 4 ? g_argv[3] : NULL;
    if (address == NULL || address[0] == '\0') {
        note(@"broker address is missing");
        return;
    }
    const char *colon = strrchr(address, ':');
    if (colon == NULL || colon == address || colon[1] == '\0') {
        note(@"broker address has no port");
        return;
    }
    size_t host_len = (size_t)(colon - address);
    if (host_len >= 256) {
        note(@"broker host is too long");
        return;
    }
    char host[256];
    memcpy(host, address, host_len);
    host[host_len] = '\0';
    if (g_trigger != nil) {
        nw_connection_cancel(g_trigger);
        g_trigger = nil;
    }
    nw_endpoint_t endpoint = nw_endpoint_create_host(host, colon + 1);
    nw_parameters_t parameters = nw_parameters_create_secure_tcp(
        NW_PARAMETERS_DISABLE_PROTOCOL, NW_PARAMETERS_DEFAULT_CONFIGURATION);
    nw_connection_t connection = nw_connection_create(endpoint, parameters);
    nw_connection_set_queue(connection, dispatch_get_main_queue());
    nw_connection_set_state_changed_handler(
        connection, ^(nw_connection_state_t state, nw_error_t error) {
          int code = error == nil ? 0 : (int)nw_error_get_error_code(error);
          note([NSString stringWithFormat:@"nw state %d code %d", (int)state, code]);
        });
    g_trigger = connection;
    nw_connection_start(connection);
    note([NSString stringWithFormat:@"nw trigger %s", address]);
}

static void run_client(void);

static void *client_thread(void *context) {
    (void)context;
    run_client();
    return NULL;
}

// The current-thread runtime polls on this thread. A GCD pool thread is
// 512 KiB. The debug `ws-tls` handshake overflows that and iOS reports
// signal 10. Eight mebibytes leaves room for the rustls call stack.
static void start_client_thread(void) {
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0) {
        note(@"client thread attributes were not created");
        exit(1);
    }
    if (pthread_attr_setstacksize(&attr, 8 * 1024 * 1024) != 0) {
        note(@"client thread stack was not accepted");
        pthread_attr_destroy(&attr);
        exit(1);
    }
    pthread_attr_set_qos_class_np(&attr, QOS_CLASS_USER_INITIATED, 0);
    pthread_t thread;
    int created = pthread_create(&thread, &attr, client_thread, NULL);
    pthread_attr_destroy(&attr);
    if (created != 0) {
        note(@"client thread was not started");
        exit(1);
    }
    pthread_detach(thread);
}

static void run_client(void) {
    note(@"scene ready");
    int status = 1;
    for (int attempt = 0; attempt < 8; attempt++) {
        dispatch_sync(dispatch_get_main_queue(), ^{
          UIApplicationState app = UIApplication.sharedApplication.applicationState;
          note([NSString stringWithFormat:@"app state %ld", (long)app]);
          trigger_local_network();
        });
        sleep(3);
        status = json_rpc_cli_main();
        if (status == 0) {
            break;
        }
        note(@"waiting for Local Network");
        sleep(15);
    }
    note([NSString stringWithFormat:@"exit %d", status]);
    exit(status);
}

@interface LocalNetworkDelegate : UIResponder <UIApplicationDelegate>
@end

@implementation LocalNetworkDelegate
@end

@interface LocalNetworkScene : UIResponder <UIWindowSceneDelegate>
@property(nonatomic, strong) UIWindow *window;
@end

@implementation LocalNetworkScene
- (void)scene:(UIScene *)scene
    willConnectToSession:(UISceneSession *)session
                 options:(UISceneConnectionOptions *)options {
    (void)session;
    (void)options;
    note(@"scene");
    if (![scene isKindOfClass:[UIWindowScene class]]) {
        note(@"scene was not a window");
        exit(1);
    }
    if (self.window == nil) {
        self.window = [[UIWindow alloc] initWithWindowScene:(UIWindowScene *)scene];
        UIViewController *controller = [[UIViewController alloc] init];
        self.window.rootViewController = controller;
        self.window.backgroundColor = [UIColor systemBackgroundColor];
        [self.window makeKeyAndVisible];
        UILabel *label = [[UILabel alloc] initWithFrame:CGRectMake(24, 120, 320, 160)];
        label.text = @"json-rpc-cli\nAllow Local Network";
        label.numberOfLines = 0;
        label.textColor = [UIColor labelColor];
        [controller.view addSubview:label];
    }
    dispatch_once(&g_once, ^{
      dispatch_async(dispatch_get_main_queue(), ^{
        start_client_thread();
      });
    });
}
@end

int main(int argc, char **argv) {
    g_argc = argc;
    g_argv = argv;
    signal(SIGPIPE, SIG_IGN);
    fprintf(stdout, "shell argc %d\n", argc);
    fflush(stdout);
    write_args();
    @autoreleasepool {
        (void)[LocalNetworkScene class];
        return UIApplicationMain(argc, argv, nil,
                                  NSStringFromClass([LocalNetworkDelegate class]));
    }
}
