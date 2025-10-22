import random
import math

class LocationSimulator:
    """Simulate GPS movement of delivery partner"""
    
    def __init__(self, start_lat=40.7128, start_lon=-74.0060):
        self.current_lat = start_lat
        self.current_lon = start_lon
        
    def get_next_location(self):
        """Generate next GPS coordinate (simulating movement)"""
        # Move by small random amount (approx 50-100 meters)
        delta_lat = random.uniform(-0.001, 0.001)
        delta_lon = random.uniform(-0.001, 0.001)
        
        self.current_lat += delta_lat
        self.current_lon += delta_lon
        
        return {
            'latitude': round(self.current_lat, 6),
            'longitude': round(self.current_lon, 6)
        }
    
    def reset(self):
        """Reset to starting position"""
        self.current_lat = 40.7128 + random.uniform(-0.01, 0.01)
        self.current_lon = -74.0060 + random.uniform(-0.01, 0.01)
