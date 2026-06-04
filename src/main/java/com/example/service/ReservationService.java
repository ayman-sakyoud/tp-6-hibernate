package com.example.service;

import com.example.model.Reservation;
import java.util.Optional;

public interface ReservationService {
    Reservation save(Reservation entity);
    Optional<Reservation> findById(Long id);
    void update(Reservation entity);
    void delete(Reservation entity);
}