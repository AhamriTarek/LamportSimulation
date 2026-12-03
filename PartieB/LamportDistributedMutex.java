import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class LamportDistributedMutex {
    private static final long REQUEST_TIMEOUT_MS = 12_000;
    private static final long REQUEST_RETRY_MS = 900;
    private static final int MAX_NETWORK_ATTEMPTS = 10;

    private enum TypeMessage {
        REQUEST,
        REPLY,
        RELEASE
    }

    private static final class Message {
        private final TypeMessage type;
        private final int timestamp;
        private final int senderId;
        private final int requestId;

        private Message(TypeMessage type, int timestamp, int senderId, int requestId) {
            this.type = type;
            this.timestamp = timestamp;
            this.senderId = senderId;
            this.requestId = requestId;
        }
    }

    private static final class CanalReseau {
        private final ScheduledExecutorService executor;
        private final double lossProbability;
        private final int minDelayMs;
        private final int maxDelayMs;
        private final ConcurrentHashMap<String, Route> routes = new ConcurrentHashMap<>();
        private final AtomicInteger messageAttempts = new AtomicInteger();
        private final AtomicInteger lostPackets = new AtomicInteger();
        private final AtomicInteger abandonedMessages = new AtomicInteger();
        private final AtomicInteger pendingMessages = new AtomicInteger();
        private final Object idleMonitor = new Object();

        private static final class Transmission {
            private final Processus source;
            private final Processus destination;
            private final Message message;

            private Transmission(Processus source, Processus destination, Message message) {
                this.source = source;
                this.destination = destination;
                this.message = message;
            }
        }

        private static final class Route {
            private final java.util.Queue<Transmission> messages =
                    new java.util.ArrayDeque<>();
            private boolean active;
        }

        private CanalReseau(int processCount, double lossProbability, int minDelayMs,
                int maxDelayMs) {
            this.executor = Executors.newScheduledThreadPool(
                    Math.max(4, Math.min(16, processCount * 2)));
            this.lossProbability = lossProbability;
            this.minDelayMs = minDelayMs;
            this.maxDelayMs = maxDelayMs;
        }

        private void envoyerMessage(Processus source, Processus destination, Message message) {
            if (!source.estEnLigne() || !destination.estEnLigne()) {
                return;
            }
            String routeId = source.id + "->" + destination.id;
            Route route = routes.computeIfAbsent(routeId, key -> new Route());
            boolean demarrer;
            synchronized (route) {
                route.messages.add(new Transmission(source, destination, message));
                demarrer = !route.active;
                route.active = true;
            }
            pendingMessages.incrementAndGet();
            if (demarrer) {
                programmerTentative(route, 1);
            }
        }

        private void programmerTentative(Route route, int numeroTentative) {
            int delay = minDelayMs + ThreadLocalRandom.current()
                    .nextInt(maxDelayMs - minDelayMs + 1);
            executor.schedule(() -> tenterEnvoi(route, numeroTentative),
                    delay, TimeUnit.MILLISECONDS);
        }

        private void tenterEnvoi(Route route, int numeroTentative) {
            Transmission transmission;
            synchronized (route) {
                transmission = route.messages.peek();
            }
            if (transmission == null) {
                return;
            }

            if (!transmission.source.estEnLigne()
                    || !transmission.destination.estEnLigne()) {
                terminerTransmission(route);
                return;
            }

            messageAttempts.incrementAndGet();
            if (ThreadLocalRandom.current().nextDouble() < lossProbability) {
                lostPackets.incrementAndGet();
                if (numeroTentative < MAX_NETWORK_ATTEMPTS
                        && transmission.source.estEnLigne()
                        && transmission.destination.estEnLigne()) {
                    programmerTentative(route, numeroTentative + 1);
                } else {
                    abandonedMessages.incrementAndGet();
                    terminerTransmission(route);
                }
                return;
            }

            transmission.destination.recevoirMessage(transmission.message);
            terminerTransmission(route);
        }

        private void terminerTransmission(Route route) {
            boolean messageSuivant;
            synchronized (route) {
                route.messages.poll();
                messageSuivant = !route.messages.isEmpty();
                if (!messageSuivant) {
                    route.active = false;
                }
            }
            if (pendingMessages.decrementAndGet() == 0) {
                synchronized (idleMonitor) {
                    idleMonitor.notifyAll();
                }
            }
            if (messageSuivant) {
                programmerTentative(route, 1);
            }
        }

        private void attendreFinDesMessages() throws InterruptedException {
            long deadline = System.currentTimeMillis() + 15_000;
            synchronized (idleMonitor) {
                while (pendingMessages.get() > 0) {
                    long remaining = deadline - System.currentTimeMillis();
                    if (remaining <= 0) {
                        break;
                    }
                    idleMonitor.wait(remaining);
                }
            }
            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);
            if (!executor.isTerminated()) {
                executor.shutdownNow();
            }
        }
    }

    private static final class Simulation {
        private final List<Processus> processus = new ArrayList<>();
        private final CanalReseau canal;
        private final ScheduledExecutorService planificateurPannes =
                Executors.newSingleThreadScheduledExecutor();
        private final AtomicLong totalAttenteMs = new AtomicLong();
        private final AtomicInteger demandesTerminees = new AtomicInteger();
        private final AtomicInteger demandesAbandonnees = new AtomicInteger();
        private final AtomicInteger dansSectionCritique = new AtomicInteger();
        private final AtomicInteger maximumSimultane = new AtomicInteger();
        private final Object affichage = new Object();
        private final int rounds;
        private final int dureeSCMinMs;
        private final int dureeSCMaxMs;
        private final boolean verbose;

        private Simulation(int processCount, int rounds, double failureProbability,
                double lossProbability, int minNetworkDelayMs, int maxNetworkDelayMs,
                int dureeSCMinMs, int dureeSCMaxMs, boolean verbose) {
            this.rounds = rounds;
            this.dureeSCMinMs = dureeSCMinMs;
            this.dureeSCMaxMs = dureeSCMaxMs;
            this.verbose = verbose;
            this.canal = new CanalReseau(
                    processCount, lossProbability, minNetworkDelayMs, maxNetworkDelayMs);

            for (int id = 0; id < processCount; id++) {
                processus.add(new Processus(id, this, canal));
            }
            for (Processus process : processus) {
                process.setAutres(processus);
            }

            Random random = new Random();
            for (Processus process : processus) {
                if (random.nextDouble() < failureProbability) {
                    long panneApresMs = 2_000 + random.nextInt(4_001);
                    planificateurPannes.schedule(
                            () -> tomberEnPanne(process),
                            panneApresMs, TimeUnit.MILLISECONDS);
                }
            }
        }

        private void executer() throws InterruptedException {
            for (Processus process : processus) {
                process.start();
            }
            for (Processus process : processus) {
                process.join();
            }

            planificateurPannes.shutdownNow();
            canal.attendreFinDesMessages();
        }

        private void tomberEnPanne(Processus process) {
            if (process.panne()) {
                return;
            }
            afficher("P" + process.id + " tombe en panne.");
            process.marquerEnPanne();
            for (Processus autre : processus) {
                autre.retirerDemandesDe(process.id);
            }
        }

        private List<Processus> processusEnLigneSauf(Processus source) {
            List<Processus> enLigne = new ArrayList<>();
            for (Processus process : processus) {
                if (process != source && process.estEnLigne()) {
                    enLigne.add(process);
                }
            }
            return enLigne;
        }

        private void entrerSC(Processus process) {
            int courant = dansSectionCritique.incrementAndGet();
            maximumSimultane.accumulateAndGet(courant, Math::max);
            if (courant > 1) {
                afficher("ERREUR: plusieurs processus sont en section critique !");
            }
        }

        private void sortirSC() {
            dansSectionCritique.decrementAndGet();
        }

        private void enregistrerAttente(long attenteMs) {
            totalAttenteMs.addAndGet(attenteMs);
            demandesTerminees.incrementAndGet();
        }

        private void enregistrerAbandon() {
            demandesAbandonnees.incrementAndGet();
        }

        private void afficher(String texte) {
            if (verbose) {
                synchronized (affichage) {
                    System.out.println(texte);
                }
            }
        }

        private void afficherStatistiques() {
            int terminees = demandesTerminees.get();
            double attenteMoyenne = terminees == 0 ? 0.0
                    : (double) totalAttenteMs.get() / terminees;
            int pannes = (int) processus.stream().filter(Processus::panne).count();

            System.out.println("\n===== STATISTIQUES =====");
            System.out.println("Processus simulés : " + processus.size());
            System.out.println("Processus en panne : " + pannes);
            System.out.println("Messages transmis (tentatives réseau) : "
                    + canal.messageAttempts.get());
            System.out.println("Paquets perdus puis retentés : " + canal.lostPackets.get());
            System.out.println("Messages abandonnés après "
                    + MAX_NETWORK_ATTEMPTS + " tentatives : "
                    + canal.abandonedMessages.get());
            System.out.println("Demandes SC terminées : " + terminees);
            System.out.println("Demandes SC expirées : " + demandesAbandonnees.get());
            System.out.printf("Temps moyen d'attente avant SC : %.2f ms%n", attenteMoyenne);
            System.out.println("Maximum de processus simultanés en SC : "
                    + maximumSimultane.get());
            System.out.println("========================");
        }
    }

    private static final class Processus extends Thread {
        private final int id;
        private final Simulation simulation;
        private final CanalReseau canal;
        private final PriorityQueue<Message> fileRequetes = new PriorityQueue<>(
                Comparator.comparingInt((Message message) -> message.timestamp)
                        .thenComparingInt(message -> message.senderId)
                        .thenComparingInt(message -> message.requestId));
        private final Set<Integer> reponsesRecues = ConcurrentHashMap.newKeySet();
        private volatile boolean enPanne;
        private volatile boolean enSC;
        private volatile Thread worker;
        private List<Processus> autres = new ArrayList<>();
        private int horlogeLamport;
        private int prochainRequestId;
        private Message demandeActive;

        private Processus(int id, Simulation simulation, CanalReseau canal) {
            super("Processus-" + id);
            this.id = id;
            this.simulation = simulation;
            this.canal = canal;
        }

        private void setAutres(List<Processus> autres) {
            this.autres = autres;
        }

        private boolean estEnLigne() {
            return !enPanne;
        }

        private boolean panne() {
            return enPanne;
        }

        private synchronized void marquerEnPanne() {
            if (enPanne) {
                return;
            }
            enPanne = true;
            if (enSC) {
                enSC = false;
                simulation.sortirSC();
            }
            notifyAll();
            Thread currentWorker = worker;
            if (currentWorker != null) {
                currentWorker.interrupt();
            }
        }

        private synchronized Message nouveauMessage(TypeMessage type, int requestId) {
            horlogeLamport++;
            return new Message(type, horlogeLamport, id, requestId);
        }

        private void envoyerAProcessusActifs(Message message) {
            for (Processus autre : simulation.processusEnLigneSauf(this)) {
                canal.envoyerMessage(this, autre, message);
            }
        }

        private synchronized void recevoirMessage(Message message) {
            if (enPanne) {
                return;
            }
            horlogeLamport = Math.max(horlogeLamport, message.timestamp) + 1;
            switch (message.type) {
                case REQUEST:
                    ajouterRequete(message);
                    Message reponse = nouveauMessage(TypeMessage.REPLY, message.requestId);
                    Processus source = trouverProcessus(message.senderId);
                    if (source != null) {
                        canal.envoyerMessage(this, source, reponse);
                    }
                    break;
                case REPLY:
                    if (demandeActive != null
                            && demandeActive.requestId == message.requestId) {
                        reponsesRecues.add(message.senderId);
                        notifyAll();
                    }
                    break;
                case RELEASE:
                    boolean retiree = fileRequetes.removeIf(
                            demande -> demande.senderId == message.senderId
                                    && demande.requestId == message.requestId);
                    if (retiree) {
                        afficherFile();
                        notifyAll();
                    }
                    break;
                default:
                    throw new IllegalStateException("Type de message inconnu");
            }
        }

        private synchronized void ajouterRequete(Message message) {
            boolean dejaPresente = fileRequetes.stream().anyMatch(demande ->
                    demande.senderId == message.senderId
                            && demande.requestId == message.requestId);
            if (!dejaPresente) {
                fileRequetes.add(message);
                afficherFile();
                notifyAll();
            }
        }

        private synchronized void retirerDemandesDe(int processId) {
            if (fileRequetes.removeIf(demande -> demande.senderId == processId)) {
                afficherFile();
                notifyAll();
            }
        }

        private synchronized boolean estPretePourSC(Message demande) {
            for (Processus autre : autres) {
                if (autre != this && autre.estEnLigne()
                        && !reponsesRecues.contains(autre.id)) {
                    return false;
                }
            }
            Message premiere = fileRequetes.peek();
            return premiere != null && premiere.senderId == id
                    && premiere.requestId == demande.requestId;
        }

        private synchronized boolean attendEncoreDesReponses() {
            for (Processus autre : autres) {
                if (autre != this && autre.estEnLigne()
                        && !reponsesRecues.contains(autre.id)) {
                    return true;
                }
            }
            return false;
        }

        private Processus trouverProcessus(int processId) {
            for (Processus process : autres) {
                if (process.id == processId) {
                    return process;
                }
            }
            return null;
        }

        private void demanderSectionCritique() throws InterruptedException {
            final Message demande;
            final long debutAttente = System.nanoTime();
            synchronized (this) {
                if (enPanne) {
                    return;
                }
                int requestId = ++prochainRequestId;
                horlogeLamport++;
                demande = new Message(TypeMessage.REQUEST, horlogeLamport, id, requestId);
                demandeActive = demande;
                reponsesRecues.clear();
                fileRequetes.add(demande);
                simulation.afficher("P" + id + " demande la section critique "
                        + "(t=" + horlogeLamport + ").");
                afficherFile();
            }

            try {
                envoyerAProcessusActifs(demande);
                long echeance = System.currentTimeMillis() + REQUEST_TIMEOUT_MS;
                long prochainRenvoi = System.currentTimeMillis() + REQUEST_RETRY_MS;

                while (estEnLigne() && System.currentTimeMillis() < echeance) {
                    if (estPretePourSC(demande)) {
                        long attenteMs = TimeUnit.NANOSECONDS.toMillis(
                                System.nanoTime() - debutAttente);
                        simulation.enregistrerAttente(attenteMs);
                        entrerEtSortirSC(demande);
                        return;
                    }

                    if (System.currentTimeMillis() >= prochainRenvoi
                            && attendEncoreDesReponses()) {
                        envoyerAProcessusActifs(demande);
                        prochainRenvoi = System.currentTimeMillis() + REQUEST_RETRY_MS;
                    }
                    Thread.sleep(50);
                }

                if (estEnLigne()) {
                    simulation.afficher("P" + id + " expire sa demande SC "
                            + "(réponses ou réseau indisponibles).");
                    simulation.enregistrerAbandon();
                }
            } finally {
                terminerDemande(demande);
            }
        }

        private void entrerEtSortirSC(Message demande) throws InterruptedException {
            synchronized (this) {
                if (enPanne || demandeActive != demande) {
                    return;
                }
                enSC = true;
                simulation.entrerSC(this);
                simulation.afficher("==> P" + id + " entre en SC (t="
                        + horlogeLamport + ")");
            }

            try {
                int duree = simulation.dureeSCMinMs + ThreadLocalRandom.current()
                        .nextInt(simulation.dureeSCMaxMs
                                - simulation.dureeSCMinMs + 1);
                Thread.sleep(duree);
            } finally {
                synchronized (this) {
                    if (enSC) {
                        enSC = false;
                        simulation.sortirSC();
                        simulation.afficher("<== P" + id + " quitte la SC.");
                    }
                }
            }
        }

        private void terminerDemande(Message demande) {
            boolean diffuserLiberation;
            synchronized (this) {
                fileRequetes.removeIf(message -> message.senderId == id
                        && message.requestId == demande.requestId);
                diffuserLiberation = !enPanne;
                if (demandeActive == demande) {
                    demandeActive = null;
                }
                afficherFile();
                notifyAll();
            }
            if (diffuserLiberation) {
                envoyerAProcessusActifs(
                        nouveauMessage(TypeMessage.RELEASE, demande.requestId));
            }
        }

        private synchronized void afficherFile() {
            StringBuilder output = new StringBuilder("File de demandes de P")
                    .append(id).append(": [");
            List<Message> demandesTriees = new ArrayList<>(fileRequetes);
            demandesTriees.sort(Comparator
                    .comparingInt((Message message) -> message.timestamp)
                    .thenComparingInt(message -> message.senderId)
                    .thenComparingInt(message -> message.requestId));
            boolean premiere = true;
            for (Message demande : demandesTriees) {
                if (!premiere) {
                    output.append(", ");
                }
                output.append("P").append(demande.senderId)
                        .append("@t=").append(demande.timestamp);
                premiere = false;
            }
            output.append("]");
            simulation.afficher(output.toString());
        }

        @Override
        public void run() {
            worker = Thread.currentThread();
            Random random = new Random();
            try {
                for (int tour = 0; tour < simulation.rounds && estEnLigne(); tour++) {
                    Thread.sleep(300 + random.nextInt(700));
                    demanderSectionCritique();
                }
            } catch (InterruptedException exception) {
                if (!enPanne) {
                    Thread.currentThread().interrupt();
                }
            } finally {
                worker = null;
            }
        }
    }

    private static void validerProbabilite(String nom, double valeur) {
        if (Double.isNaN(valeur) || valeur < 0.0 || valeur > 1.0) {
            throw new IllegalArgumentException(
                    nom + " doit être comprise entre 0.0 et 1.0.");
        }
    }

    private static void validerProcessusEtTours(int processus, int tours) {
        if (processus < 2) {
            throw new IllegalArgumentException("Il faut au moins 2 processus.");
        }
        if (tours < 1) {
            throw new IllegalArgumentException("Le nombre de tours doit être positif.");
        }
    }

    private static Simulation nouvelleSimulation(int processus, int tours,
            double probabilitePanne, double probabilitePerte,
            int delaiMinMs, int delaiMaxMs, int dureeSCMinMs, int dureeSCMaxMs,
            boolean verbose) {
        validerProcessusEtTours(processus, tours);
        validerProbabilite("La probabilité de panne", probabilitePanne);
        validerProbabilite("La probabilité de perte", probabilitePerte);
        return new Simulation(processus, tours, probabilitePanne, probabilitePerte,
                delaiMinMs, delaiMaxMs, dureeSCMinMs, dureeSCMaxMs, verbose);
    }

    private static void afficherGraphe(int maxProcessus) throws InterruptedException {
        if (maxProcessus < 2) {
            throw new IllegalArgumentException("Le maximum doit être au moins 2.");
        }
        System.out.println("Graphe des messages échangés (1 demande par processus)");
        System.out.println("Processus | Messages | Graphe");
        for (int count = 2; count <= maxProcessus; count++) {
            Simulation simulation = nouvelleSimulation(
                    count, 1, 0.0, 0.0, 1, 5, 1, 5, false);
            simulation.executer();
            int messages = simulation.canal.messageAttempts.get();
            System.out.printf("%9d | %8d | %s%n",
                    count, messages, barres(messages));
        }
    }

    private static String barres(int messages) {
        StringBuilder graph = new StringBuilder();
        int longueur = Math.min(messages / 3, 60);
        for (int i = 0; i < longueur; i++) {
            graph.append('#');
        }
        return graph.toString();
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length > 0 && "--graph".equals(args[0])) {
            int maxProcessus = args.length > 1 ? Integer.parseInt(args[1]) : 10;
            afficherGraphe(maxProcessus);
            return;
        }

        int processus = args.length > 0 ? Integer.parseInt(args[0]) : 3;
        int tours = args.length > 1 ? Integer.parseInt(args[1]) : 2;
        double probabilitePanne = args.length > 2
                ? Double.parseDouble(args[2]) : 0.0;
        double probabilitePerte = args.length > 3
                ? Double.parseDouble(args[3]) : 0.0;

        Simulation simulation = nouvelleSimulation(
                processus, tours, probabilitePanne, probabilitePerte,
                300, 800, 1_000, 2_000, true);
        simulation.executer();
        simulation.afficherStatistiques();
    }
}
