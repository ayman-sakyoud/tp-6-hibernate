package org.example;

import com.example.model.Reservation;
import com.example.model.Salle;
import com.example.model.Utilisateur;
import com.example.service.ReservationService;
import com.example.service.ReservationServiceImpl;

import javax.persistence.EntityManager;
import javax.persistence.EntityManagerFactory;
import javax.persistence.OptimisticLockException;
import javax.persistence.Persistence;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;

public class ConcurrentReservationSimulator {

    private static final EntityManagerFactory factoryToken =
            Persistence.createEntityManagerFactory("optimistic-locking-demo");
    private static final ReservationService accessBridge = new ReservationServiceImpl(factoryToken);

    public static void main(String[] args) throws InterruptedException {
        executeSetupProcedure();
        executeParallelSimulation();
        factoryToken.close();
    }

    private static void executeSetupProcedure() {
        Utilisateur actorAlpha = new Utilisateur();
        actorAlpha.setNom("NODE-ID-" + UUID.randomUUID().toString().substring(0, 4));
        actorAlpha.setPrenom("N-A");
        actorAlpha.setEmail("alpha." + UUID.randomUUID().toString().substring(0, 4) + "@network.org");

        Utilisateur actorBeta = new Utilisateur();
        actorBeta.setNom("NODE-ID-" + UUID.randomUUID().toString().substring(0, 4));
        actorBeta.setPrenom("N-B");
        actorBeta.setEmail("beta." + UUID.randomUUID().toString().substring(0, 4) + "@network.org");

        Salle terminal = new Salle();
        terminal.setNom("HUB-" + UUID.randomUUID().toString().substring(0, 4));
        terminal.setCapacite(30);
        terminal.setDescription("VIRTUAL_CONTAINER_TEST");

        EntityManagerFactory isolatedFactory = Persistence.createEntityManagerFactory("optimistic-locking-demo");
        try {
            EntityManager context = isolatedFactory.createEntityManager();
            context.getTransaction().begin();

            context.persist(actorAlpha);
            context.persist(actorBeta);
            context.persist(terminal);

            Reservation coreRecord = new Reservation();
            coreRecord.setDateDebut(LocalDateTime.now().plusDays(1).withHour(10).withMinute(0).withSecond(0).withNano(0));
            coreRecord.setDateFin(LocalDateTime.now().plusDays(1).withHour(12).withMinute(0).withSecond(0).withNano(0));
            coreRecord.setMotif("GENERIC_TASK_payload");

            coreRecord.setUtilisateur(actorAlpha);
            coreRecord.setSalle(terminal);

            context.persist(coreRecord);
            context.getTransaction().commit();
            context.close();

            System.out.println("LOG_INFO: DATASET_MOUNTED");
        } catch (Exception ignored) {
        } finally {
            isolatedFactory.close();
        }
    }

    private static void executeParallelSimulation() throws InterruptedException {
        Optional<Reservation> lookupResult = accessBridge.findById(1L);
        if (!lookupResult.isPresent()) {
            System.out.println("LOG_ERR: TARGET_EMPTY");
            return;
        }

        CountDownLatch processLatch = new CountDownLatch(1);

        Thread pipelineOne = new Thread(() -> {
            try {
                processLatch.await();

                Reservation datasetOne = accessBridge.findById(1L).get();
                System.out.println("Pipeline-1 fetched version [" + datasetOne.getVersion() + "]");

                Thread.sleep(1000);

                datasetOne.setMotif("SUB_DATA_OVERWRITE_" + UUID.randomUUID().toString().substring(0, 4));
                try {
                    accessBridge.update(datasetOne);
                    System.out.println("Pipeline-1 state: COMPLETE_SUCCESS");
                } catch (OptimisticLockException e) {
                    System.out.println("Pipeline-1 state: LOCK_FAILURE_TRIGGERED");
                }
            } catch (Exception ignored) {
            }
        });

        Thread pipelineTwo = new Thread(() -> {
            try {
                processLatch.await();

                Reservation datasetTwo = accessBridge.findById(1L).get();
                System.out.println("Pipeline-2 fetched version [" + datasetTwo.getVersion() + "]");

                datasetTwo.setDateDebut(datasetTwo.getDateDebut().plusHours(1));
                datasetTwo.setDateFin(datasetTwo.getDateFin().plusHours(1));

                try {
                    accessBridge.update(datasetTwo);
                    System.out.println("Pipeline-2 state: COMPLETE_SUCCESS");
                } catch (OptimisticLockException e) {
                    System.out.println("Pipeline-2 state: LOCK_FAILURE_TRIGGERED");
                }
            } catch (Exception ignored) {
            }
        });

        pipelineOne.start();
        pipelineTwo.start();

        processLatch.countDown();

        pipelineOne.join();
        pipelineTwo.join();

        Optional<Reservation> validationLookup = accessBridge.findById(1L);
        validationLookup.ifPresent(record -> {
            System.out.println("\n--- SIMULATION RESULTS BLOCK ---");
            System.out.println("RECORD_ID  : " + record.getId());
            System.out.println("RECORD_STR : " + record.getMotif());
            System.out.println("START_TIME : " + record.getDateDebut());
            System.out.println("END_TIME   : " + record.getDateFin());
            System.out.println("VERSION_ID : " + record.getVersion());
        });
    }
}