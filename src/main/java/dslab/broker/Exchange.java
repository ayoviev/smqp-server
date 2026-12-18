package dslab.broker;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;


public abstract class Exchange{
    protected final String name;
    protected final String type;

    protected List<Binding> bindings = new CopyOnWriteArrayList<>();

    protected Exchange(String name, String type){
        this.name = name;
        this.type = type;
    }

    public String getName(){
        return name;
    }

    public String getType(){
        return type;
    }

    public void bind(BQueue queue, String bindingKey){
        bindings.add(new Binding(queue, bindingKey));
    }

    public abstract List<BQueue> route(String routingKey);

    public void publish(String routingKey, String message){
        List<BQueue> queues = route(routingKey);
        queues.forEach(q -> q.addMessage(message));
    }

    protected record Binding(BQueue queue, String bindingKey){}

    // Default Exchange (routes by queue name, not bindings)
    public static class DefaultExchange extends Exchange{
        private final java.util.concurrent.ConcurrentHashMap<String, BQueue> allQueues;
        
        public DefaultExchange(String name, java.util.concurrent.ConcurrentHashMap<String, BQueue> queues){
            super(name, "default");
            this.allQueues = queues;
        }
        
        @Override
        public String getType() {
            return "default";
        }
        
        @Override
        public List<BQueue> route(String routingKey) {
            // For default exchange, routing key IS the queue name
            BQueue queue = allQueues.get(routingKey);
            return queue != null ? List.of(queue) : List.of();
        }
    }

    // Direct Exchange 
    public static class DirectExchange extends Exchange{
        public DirectExchange(String name){
            super(name, "direct");
        }

        @Override
        public List<BQueue> route(String routingKey) {
            return bindings.stream()
                .filter(b -> b.bindingKey().equals(routingKey))
                .map(Binding::queue)
                .collect(Collectors.toList());
        }
    }

    // Fanout Exchange
    public static class FanoutExchange extends Exchange{
        public FanoutExchange(String name){
            super(name, "fanout");
        }

        @Override
        public List<BQueue> route(String routingKey) {
            return bindings.stream()
                .map(Binding::queue)
                .collect(Collectors.toList());
        }
    }

    // Topic Exchange
    public static class TopicExchange extends Exchange{
        private final TrieNode root = new TrieNode();
        public TopicExchange(String name){
            super(name, "topic");
        }

        @Override
        public void bind(BQueue queue, String bindingKey){
            super.bind(queue, bindingKey);
            addBindingToTrie(queue, bindingKey);
        }

        @Override
        public List<BQueue> route(String routingKey) {
            Set<BQueue> matchedQueues = new java.util.HashSet<>();
            String[] parts = routingKey.split("\\.");

            // Start collecting from root
            collect(root, parts, 0, matchedQueues);

            return new ArrayList<>(matchedQueues);
        }

        private void addBindingToTrie(BQueue queue, String bindingKey){
            String[] parts = bindingKey.split("\\.");
            TrieNode current = root;

            for(String part : parts){
                current = current.children.computeIfAbsent(part, k -> new TrieNode());
            }

            // Add queue to the leaf node
            current.queues.add(queue);
        }

        // Recursively collects queues matching the routing key parts.
        private void collect(TrieNode node, String[] parts, int index, Set<BQueue> matchedQueues){
            // Base Case: If we have consumed the entire routing key
            if(index == parts.length){
                matchedQueues.addAll(node.queues);

                // Edge Case: If the current node has a '#' child, it can match "zero more words" 
                // ("animals.#" matches "animals")
                if(node.children.containsKey("#")){
                    collect(node.children.get("#"), parts, index, matchedQueues);
                }
            return;
            }

            String token = parts[index];

            // Exact match
            if(node.children.containsKey(token)){
                collect(node.children.get(token), parts, index + 1, matchedQueues);
            }

            // Exactly one word match
            if(node.children.containsKey("*")){
                collect(node.children.get("*"), parts, index + 1, matchedQueues);
            }

            // Zer or more word match
            if(node.children.containsKey("#")){
                TrieNode hashNode = node.children.get("#");

                // Matches zero words
                collect(hashNode, parts, index, matchedQueues);

                // Matches 1 word
                collect(node, parts, index + 1, matchedQueues);
            }



        }

        
        private static class TrieNode {
            // Thread-safe map for children nodes
            final java.util.Map<String, TrieNode> children = new java.util.concurrent.ConcurrentHashMap<>();
            // Thread-safe set for queues bound at this node
            final Set<BQueue> queues = java.util.Collections.synchronizedSet(new java.util.HashSet<>());
        }
    }

    

}
