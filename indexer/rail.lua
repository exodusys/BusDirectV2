-- Profil OSRM « voies ferrées » pour BusDirect : trains, trams, métros, funiculaires et téléphériques (OpenStreetMap)
api_version = 4
function setup()
  return {
    properties = { weight_name = 'duration', max_speed_for_map_matching = 200 / 3.6, use_turn_restrictions = false, continue_straight_at_waypoint = false, u_turn_penalty = 0 },
    default_mode = mode.train, default_speed = 80
  }
end
local SPEED = { rail = 100, light_rail = 60, subway = 60, tram = 40, narrow_gauge = 70, funicular = 15, monorail = 40 }
local AERIAL_SPEED = { cable_car = 25, gondola = 20, chair_lift = 12, mixed_lift = 20 } -- v479
function process_node(profile, node, result, relations) end
function process_way(profile, way, result, relations)
  local r = way:get_value_by_key('railway')
  local sp = r and SPEED[r] or AERIAL_SPEED[way:get_value_by_key('aerialway') or ''] -- v479 : téléphériques
  if not sp then return end
  local svc = way:get_value_by_key('service')
  if svc == 'siding' or svc == 'yard' or svc == 'spur' or svc == 'crossover' then sp = 15 end
  result.forward_mode = mode.train; result.backward_mode = mode.train
  result.forward_speed = sp; result.backward_speed = sp
end
function process_turn(profile, turn) turn.duration = 0; turn.weight = 0 end
return { setup = setup, process_way = process_way, process_node = process_node, process_turn = process_turn }
