package dslab.dns;

import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.Set;
import java.util.HashSet;
import java.util.Locale;

import dslab.ComponentFactory;
import dslab.config.DNSServerConfig;

public class DNSServer implements IDNSServer {
    private int port;
    private ConcurrentHashMap<String, String> domainRegistry;
    // Manages multiple simultaneous client connections
    private ExecutorService clientExecutor;
    // Multi-threading flag to control server state
    private final AtomicBoolean running;
    private ServerSocket serverSocket;
    // Track active client sockets for proper shutdown
    private final Set<Socket> activeClients;

    public DNSServer(DNSServerConfig config) {
        this.port = config.port();
        this.domainRegistry = new ConcurrentHashMap<>();
        this.running = new AtomicBoolean(false);
        this.activeClients = Collections.synchronizedSet(new HashSet<>()); 
    }

    @Override
    public void shutdown() {
        this.running.set(false);
        if(serverSocket != null && !serverSocket.isClosed()){
            try{
                serverSocket.close();
            } catch (IOException e) {
                System.err.println("Error closing server socket: " + e.getMessage());
            }
        }

        // close all active client sockets
        closeAllActvieClientSockets();

        // stop client handler threads
        if(clientExecutor == null){
            return;
        }
        clientExecutor.shutdownNow();
    }

    @Override
    public void run() {
        if(running.get()) {
            return; // Server is already running
        }
        running.set(true);
        // "spawns" a new virtual thread for each client connection
        clientExecutor = Executors.newVirtualThreadPerTaskExecutor();
        try (ServerSocket serverSocket = new ServerSocket(port)){
            this.serverSocket = serverSocket;
            while (running.get()) {
                Socket clientSocket = serverSocket.accept();
                activeClients.add(clientSocket);
                clientExecutor.submit(() -> dnsClientHandler(clientSocket));
            }

        } catch (Exception e) {
            if (running.get()) {
                throw new RuntimeException("Error starting DNS server", e);
            }
        } finally {
            shutdown();
            clientExecutor.shutdown();
            try { 
                clientExecutor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException ie){
                Thread.currentThread().interrupt();
           }
        }
    }

    private void dnsClientHandler(Socket socket){
        try(socket;
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true)){
                out.println("ok SDP");
                String msg;
                while((msg = in.readLine()) != null){
                    String [] parts = msg.trim().split("\\s+");
                    switch(parts[0].toLowerCase(Locale.ROOT)){
                        case "register": out.println(registerHandler(parts));
                            break;
                        case "unregister" : out.println(unregisterHandler(parts));
                            break;
                        case "resolve" : out.println(resolveHandler(parts));
                            break;
                        case "exit" : out.println("ok bye");
                            return;
                        default: out.println("error usage: <command> <args>");
                    }
                    
                }
            } catch (IOException e) {
                System.err.println("Error handling DNS client: " + e.getMessage());
            } finally {
                activeClients.remove(socket);
            }
            
    }

    private String registerHandler(String[] parts){
        if(parts.length != 3){
            return "error usage: register <name> <ip:port>";
        }

        String name = parts[1];
        String ipPort = parts[2];

        domainRegistry.put(name, ipPort);
        return "ok";
    }

    private String unregisterHandler(String [] parts){
        if(parts.length != 2){
            return "error usage: unregister <name>";
        }

        String name = parts[1];
        domainRegistry.remove(name);
        return "ok";
    }

    private String resolveHandler(String [] parts){
        if(parts.length != 2){
            return "error usage: resolve <name>";
        }

        String name = parts[1];
        String ipPort = domainRegistry.get(name);
        if(ipPort == null){
            return "error domain not found";
        }
        return ipPort;
    }

    private void closeAllActvieClientSockets(){
        synchronized(activeClients){
            for(Socket socket : activeClients){
                try{
                    socket.close();
                } catch (IOException e) {
                    System.err.println("Error closing client socket: " + e.getMessage());
                }
            }
            activeClients.clear();
        }
    }



    public static void main(String[] args) {
        ComponentFactory.createDNSServer(args[0]).run();
    }
}
