package com.example.service;

import com.example.model.Reservation;
import javax.persistence.EntityManager;
import javax.persistence.EntityManagerFactory;
import java.util.Optional;

public class ReservationServiceImpl implements ReservationService {

    private final EntityManagerFactory managerFactory;

    public ReservationServiceImpl(EntityManagerFactory managerFactory) {
        this.managerFactory = managerFactory;
    }

    @Override
    public Reservation save(Reservation entity) {
        EntityManager context = managerFactory.createEntityManager();
        try {
            context.getTransaction().begin();
            context.persist(entity);
            context.getTransaction().commit();
            return entity;
        } catch (Exception ex) {
            if (context.getTransaction().isActive()) {
                context.getTransaction().rollback();
            }
            throw ex;
        } finally {
            context.close();
        }
    }

    @Override
    public Optional<Reservation> findById(Long id) {
        EntityManager context = managerFactory.createEntityManager();
        try {
            return Optional.ofNullable(context.find(Reservation.class, id));
        } finally {
            context.close();
        }
    }

    @Override
    public void update(Reservation entity) {
        EntityManager context = managerFactory.createEntityManager();
        try {
            context.getTransaction().begin();
            context.merge(entity);
            context.getTransaction().commit();
        } catch (Exception ex) {
            if (context.getTransaction().isActive()) {
                context.getTransaction().rollback();
            }
            throw ex;
        } finally {
            context.close();
        }
    }

    @Override
    public void delete(Reservation entity) {
        EntityManager context = managerFactory.createEntityManager();
        try {
            context.getTransaction().begin();
            Reservation targeted = context.contains(entity) ? entity : context.merge(entity);
            context.remove(targeted);
            context.getTransaction().commit();
        } catch (Exception ex) {
            if (context.getTransaction().isActive()) {
                context.getTransaction().rollback();
            }
            throw ex;
        } finally {
            context.close();
        }
    }
}