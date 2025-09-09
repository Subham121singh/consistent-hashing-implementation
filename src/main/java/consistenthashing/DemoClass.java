package consistenthashing;

public class DemoClass {
    public static void main(String[] args) {
        ConsistentHashRing<String> ring = new ConsistentHashRing<>(200);
        // equal weights
        ring.addNode("node-A");
        ring.addNode("node-B");
        ring.addNode("node-C");

        // weighted nodes - add more virtual nodes to higher capacity nodes
        // ring.addNode("node-D", 400); // means node would have 2x capacity.

        // now we can have different users or request to route on the nodes
        String[] keys = {"user:1", "user:2", "session:abc", "user:10", "order:99"};
        for(String k : keys){
            System.out.printf("%s -> %s%n", k, ring.get(k));
        }

        // replication factor for user 42 as 3
        System.out.println("Replicas for user:42 = "+ring.getN("user:42",3));

        // simulating node removal, only small part needs to change
        ring.removeNode("node-B");
        for(String k : keys){
            System.out.printf("%s -> %s%n", k, ring.get(k));
        }

        // add a new node
        ring.addNode("node-D", 300);
        for(String k : keys){
            System.out.printf("%s -> %s%n", k, ring.get(k));
        }
    }
}
